import { type LoadedSystem, loadSystem } from "./data.ts";
import {
	type ActionDescription,
	type Bundle,
	decodeActions,
	decodeBundle,
	revisionOf,
} from "./inspect.ts";

/**
 * The systems the pages show: the bundles it was given, read once, and every
 * running system it follows, read again as pages ask. A running system is one
 * that mounts `inspectHandler`, and it is followed in one of two ways:
 *
 *   INSPECT_LIVE=http://localhost:4700/_inspect bun run dev
 *
 * names the address where another process mounts it, several separated by
 * commas; `mount` takes the handler of one that runs where the inspector
 * does, and asks it as a function. Nothing here reads a file: a page in a
 * browser loads this module, and has no environment to name anything in.
 */

/** What the environment names, where there is one: a page has none. */
const named = (name: string): string | undefined =>
	typeof process === "undefined" ? undefined : process.env[name];

let fromFiles: ReadonlyArray<LoadedSystem> = [];

/**
 * The bundles to show beside what is followed: the data directory's when a
 * server starts, or what the serve command was given, and given again
 * whenever one of its files changes.
 */
export const show = (
	bundles: ReadonlyArray<Bundle>,
): ReadonlyArray<LoadedSystem> => {
	fromFiles = bundles.map(loadSystem);

	return fromFiles;
};

/** Opened from a page: kept until the server stops, written nowhere. */
const opened = new Map<string, LoadedSystem>();

/** Takes a bundle in, in place of any file of its name. */
export const open = (bundle: Bundle): LoadedSystem => {
	const system = { ...loadSystem(bundle), opened: true };

	opened.set(system.slug, system);

	return system;
};

/** Whether this inspector renders to files: then nothing can be sent to it. */
export const isStatic = (): boolean => named("INSPECT_STATIC") === "1";

/** A system's handler: what `inspectHandler` returns. */
export type InspectHandler = (request: Request) => Promise<Response>;

const mounted = new Map<string, InspectHandler>();

const trimmed = (address: string): string => address.trim().replace(/\/+$/, "");

/**
 * Follows a system that runs where the inspector does, in its process or in
 * its page. `address` is where the handler takes itself to be mounted, its
 * `basePath` under any origin: what the pages ask of that address is asked
 * of the handler itself, and no request is sent. What is returned stops
 * following it.
 */
export const mount = (
	address: string,
	handler: InspectHandler,
): (() => void) => {
	const at = trimmed(address);

	mounted.set(at, handler);

	return () => {
		if (mounted.get(at) === handler) mounted.delete(at);
	};
};

/**
 * Asks a followed system: its handler when it runs here, and its address
 * when it does not.
 */
export const ask = (
	source: string,
	path: string,
	init?: RequestInit,
): Promise<Response> => {
	const handler = mounted.get(source);

	return handler === undefined
		? fetch(`${source}${path}`, init)
		: handler(new Request(`${source}${path}`, init));
};

interface Followed {
	readonly system?: LoadedSystem | undefined;
	readonly readAt: number;
}

const followed = new Map<string, Followed>();

/** How long a read of a running system serves the pages that follow it. */
const FRESH_MILLIS = 200;

/**
 * The addresses being followed: those the environment names now, then those
 * of the systems mounted here.
 */
export const liveSources = (): ReadonlyArray<string> => [
	...new Set([
		...(named("INSPECT_LIVE") ?? "")
			.split(",")
			.map(trimmed)
			.filter((each) => each !== ""),
		...mounted.keys(),
	]),
];

/**
 * A form reads a field's type to choose its input. An optional field's type
 * says `| undefined` again, which `optional` already tells: without it a
 * number that may be left out is still asked for as a number.
 */
const plainFields = (
	actions: ReadonlyArray<ActionDescription>,
): ReadonlyArray<ActionDescription> =>
	actions.map((action) => ({
		...action,
		forms: action.forms.map((form) => ({
			...form,
			fields: form.fields.map((field) =>
				field.optional
					? { ...field, type: field.type.replace(/ \| undefined$/, "") }
					: field,
			),
		})),
	}));

/** What the system offers to do; nothing when it answers that it offers none. */
const actionsOf = async (
	url: string,
): Promise<ReadonlyArray<ActionDescription>> => {
	try {
		const response = await ask(url, "/actions", {
			signal: AbortSignal.timeout(2000),
		});

		return response.ok
			? plainFields(decodeActions(await response.json()).actions)
			: [];
	} catch {
		return [];
	}
};

const read = async (url: string): Promise<LoadedSystem> => {
	const response = await ask(url, "/bundle", {
		signal: AbortSignal.timeout(2000),
	});

	if (!response.ok) throw new Error(`${url} answered ${response.status}`);

	const bundle = decodeBundle(await response.json());
	const recording = bundle.recordings[0];

	return {
		...loadSystem(bundle),
		live: {
			reachable: true,
			actions: await actionsOf(url),
			...(recording === undefined
				? { revision: "", events: 0, tip: 0 }
				: revisionOf(recording)),
		},
	};
};

/**
 * Reads every followed system again, unless it was read a moment ago. One
 * that cannot be read keeps what the last read showed, marked unreachable.
 */
export const refreshLive = async (
	options: { readonly now?: boolean | undefined } = {},
): Promise<void> => {
	const urls = liveSources();

	for (const url of followed.keys()) {
		if (!urls.includes(url)) followed.delete(url);
	}

	await Promise.all(
		urls.map(async (url) => {
			const held = followed.get(url);

			if (
				options.now !== true &&
				held !== undefined &&
				Date.now() - held.readAt < FRESH_MILLIS
			) {
				return;
			}

			try {
				followed.set(url, { system: await read(url), readAt: Date.now() });
			} catch {
				const last = held?.system;

				followed.set(url, {
					readAt: Date.now(),
					system:
						last?.live === undefined
							? undefined
							: { ...last, live: { ...last.live, reachable: false } },
				});
			}
		}),
	);
};

/** Every system there is to show; a running one stands in for a file of its name. */
export const currentSystems = (): ReadonlyArray<LoadedSystem> => {
	const live = [...followed.values()].flatMap((each) =>
		each.system === undefined ? [] : [each.system],
	);

	const shown = (system: LoadedSystem) =>
		live.every((each) => each.slug !== system.slug);

	return [
		...fromFiles.filter((file) => shown(file) && !opened.has(file.slug)),
		...[...opened.values()].filter(shown),
		...live,
	];
};

/**
 * The addresses named that have never answered. A system mounted here is not
 * one of them: its address is no place a reader could look, and a handler
 * may well have nothing to show yet, as a fork does before anything is
 * forked.
 */
export const neverRead = (): ReadonlyArray<string> =>
	[...followed].flatMap(([url, each]) =>
		each.system === undefined && !mounted.has(url) ? [url] : [],
	);

/** Where a followed system is read from; nothing for one that came from a file. */
export const sourceOf = (slug: string): string | undefined => {
	for (const [url, each] of followed) {
		if (each.system?.slug === slug) return url;
	}

	return undefined;
};
