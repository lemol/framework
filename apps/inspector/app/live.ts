import { type LoadedSystem, loadSystem, loadSystems } from "./data.ts";
import {
	type ActionDescription,
	type Bundle,
	decodeActions,
	decodeBundle,
	revisionOf,
} from "./inspect.ts";

/**
 * The systems the pages show: every bundle in the data directory, read once,
 * and every running system named in `INSPECT_LIVE`, read again as pages ask.
 *
 *   INSPECT_LIVE=http://localhost:4700/_inspect bun run dev
 *
 * A running system is one that mounts `inspectHandler`; the address is where
 * it is mounted, and several are separated by commas.
 */

/**
 * Read once per process: a bundle is a file, and a file that is not one
 * should stop the server rather than a page.
 */
let fromFiles = loadSystems();

/**
 * Stands these bundles in for the data directory's: what the serve command
 * was given, and given again whenever one of its files changes.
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
export const isStatic = (): boolean => process.env.INSPECT_STATIC === "1";

interface Followed {
	readonly system?: LoadedSystem | undefined;
	readonly readAt: number;
}

const followed = new Map<string, Followed>();

/** How long a read of a running system serves the pages that follow it. */
const FRESH_MILLIS = 200;

/** The addresses being followed, as the environment names them now. */
export const liveSources = (): ReadonlyArray<string> =>
	(process.env.INSPECT_LIVE ?? "")
		.split(",")
		.map((each) => each.trim().replace(/\/+$/, ""))
		.filter((each) => each !== "");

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
		const response = await fetch(`${url}/actions`, {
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
	const response = await fetch(`${url}/bundle`, {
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

/** The addresses named that have never answered. */
export const neverRead = (): ReadonlyArray<string> =>
	[...followed].flatMap(([url, each]) =>
		each.system === undefined ? [url] : [],
	);

/** Where a followed system is read from; nothing for one that came from a file. */
export const sourceOf = (slug: string): string | undefined => {
	for (const [url, each] of followed) {
		if (each.system?.slug === slug) return url;
	}

	return undefined;
};
