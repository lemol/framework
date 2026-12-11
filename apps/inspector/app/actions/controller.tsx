import type { RemixNode } from "remix/component";
import { createController } from "remix/router";
import { composeBundles } from "../compose.ts";
import type { LoadedRecording, LoadedSystem } from "../data.ts";
import { type ActionForm, decodeActionOutcome } from "../inspect.ts";
import { to } from "../links.ts";
import {
	ask,
	currentSystems,
	isStatic,
	neverRead,
	open,
	refreshLive,
	sourceOf,
} from "../live.ts";
import { routes } from "../routes.ts";
import { type Asked, actPage, kindOf, needsJson } from "../ui/pages/act.tsx";
import {
	aggregatePage,
	catalogPage,
	lifecyclesPage,
	privacyPage,
} from "../ui/pages/described.tsx";
import { logPage } from "../ui/pages/log.tsx";
import { modelPage } from "../ui/pages/model.tsx";
import {
	conversationPage,
	integrityPage,
	operationsPage,
	streamPage,
	subjectPage,
	subjectsPage,
} from "../ui/pages/recorded.tsx";
import type { ShellProps } from "../ui/shell.tsx";

/** A page before it is drawn: what the shell is given, and the body. */
export type Page = Omit<ShellProps, "systems" | "follows" | "children"> & {
	readonly body: RemixNode;
	readonly status?: number;
};

/**
 * Draws a page as the answer to a request. A server writes a whole document;
 * a page that holds the inspector draws into the document it already is.
 */
export type Show = (
	context: {
		readonly render: (
			node: RemixNode,
			init?: ResponseInit,
		) => Response | Promise<Response>;
	},
	page: Page,
) => Response | Promise<Response>;

export interface PagesOptions {
	readonly show: Show;
	/**
	 * Set when the inspector runs in a page, with no server of its own: what
	 * is handed to it then stays in the browser.
	 */
	readonly inPage?: boolean | undefined;
}

/** A page for what is not there, with the way back. */
export const missing = (what: string): Page => ({
	view: "home",
	title: "Not in this bundle",
	lede: what,
	body: (
		<p class="note">
			<a href={to.home()}>Back to the systems this inspector holds.</a>
		</p>
	),
	status: 404,
});

const actShell = (system: LoadedSystem, asked?: Asked): Page => ({
	system,
	view: "act",
	title: `Act on ${system.description.name}`,
	lede: "What this system lets an inspector do to it, beside reading it.",
	body: actPage(system, asked),
});

/**
 * A form's values as the action's input. Everything is text when it leaves
 * a form: a number is made one again, a box that was not ticked is false,
 * and an optional field left empty is left out. A field typed as JSON is
 * read as JSON; what is not JSON is sent as the text it is, for the action
 * to say what it wanted.
 */
const jsonOr = (text: string): unknown => {
	try {
		return JSON.parse(text) as unknown;
	} catch {
		return text;
	}
};

const inputOf = (
	form: ActionForm,
	values: Readonly<Record<string, string>>,
): unknown => {
	if (needsJson(form)) return JSON.parse(values._json ?? "");

	const input: Record<string, unknown> =
		form.type === undefined ? {} : { _tag: form.type };

	for (const field of form.fields) {
		const value = values[field.path];

		if (field.type === "boolean") {
			input[field.path] = value !== undefined;
		} else if (value === undefined || (value === "" && field.optional)) {
			continue;
		} else {
			const kind = kindOf(field.type);

			input[field.path] =
				kind === "number"
					? Number(value)
					: kind === "json"
						? jsonOr(value)
						: value;
		}
	}

	return input;
};

const systemOf = (slug: string): LoadedSystem | undefined =>
	currentSystems().find((each) => each.slug === slug);

const recordingOf = (
	system: LoadedSystem | undefined,
	slug: string,
): LoadedRecording | undefined =>
	system?.recordings.find((each) => each.slug === slug);

/** Sends the reader on to another of the inspector's pages. */
const seeOther = (location: string): Response =>
	new Response(null, { status: 303, headers: { location } });

/**
 * The pages and the two forms, over whatever draws them: the same actions
 * answer a request to a server and a navigation inside a page.
 */
export const createPages = ({ show, inPage = false }: PagesOptions) =>
	createController(routes, {
		actions: {
			async home(context) {
				const first = currentSystems()[0];

				return show(
					context,
					first === undefined
						? missing(
								inPage
									? "This page holds no system."
									: "No bundle was found in the data directory.",
							)
						: {
								view: "home",
								title: "Systems",
								lede: "Each bundle is one system: what its code declares, and recordings of it running.",
								body: homeBody(inPage),
							},
				);
			},

			// A bundle handed over from the home page: read here, kept in memory,
			// and shown like any other. Nothing is written and nothing is sent on.
			async open(context) {
				const origin = context.request.headers.get("origin");

				if (origin !== null && origin !== new URL(context.request.url).origin) {
					return new Response("Not from this origin", { status: 403 });
				}

				const refused = (why: string) =>
					show(context, {
						view: "home",
						title: "Systems",
						lede: "Each bundle is one system: what its code declares, and recordings of it running.",
						body: homeBody(inPage, why),
						status: 400,
					});

				let files: ReadonlyArray<File>;

				try {
					files = (await context.request.formData())
						.getAll("bundle")
						.filter(
							(each): each is File => each instanceof File && each.size > 0,
						);
				} catch {
					return refused("What was sent is not a form with files.");
				}

				if (files.length === 0) return refused("No file was chosen.");

				if (files.reduce((sum, file) => sum + file.size, 0) > MAX_OPEN_BYTES) {
					return refused(
						"That is more than 64 MB: write a report of it instead.",
					);
				}

				try {
					const systems = composeBundles(
						await Promise.all(
							files.map(async (file) => {
								try {
									return {
										name: file.name,
										value: JSON.parse(await file.text()) as unknown,
									};
								} catch {
									throw new Error(`${file.name} is not JSON.`);
								}
							}),
						),
					).map(open);

					const only = systems.length === 1 ? systems[0] : undefined;

					return seeOther(only === undefined ? to.home() : to.model(only.slug));
				} catch (error) {
					return refused(
						error instanceof Error ? error.message : String(error),
					);
				}
			},

			async act(context) {
				const system = systemOf(context.params.system);

				return show(
					context,
					system?.live === undefined
						? missing("No running system of that name is followed here.")
						: actShell(system),
				);
			},

			openAgain() {
				return seeOther(to.home());
			},

			actAgain(context) {
				return seeOther(to.act(context.params.system));
			},

			// A form's answer is the page again, with what came of it where it was
			// asked: it works without script, and the address stays the page's own.
			async actRun(context) {
				const system = systemOf(context.params.system);
				const source = sourceOf(context.params.system);

				const action = system?.live?.actions.find(
					(each) => each.name === context.params.action,
				);

				if (
					system === undefined ||
					source === undefined ||
					action === undefined
				) {
					return show(
						context,
						missing("This system offers no action of that name."),
					);
				}

				// Only this inspector's own pages may ask: a form on another site
				// would arrive saying where it came from.
				const origin = context.request.headers.get("origin");

				if (origin !== null && origin !== new URL(context.request.url).origin) {
					return new Response("Not from this origin", { status: 403 });
				}

				const data = await context.request.formData();
				const type = data.get("_type");

				const form = action.forms.find(
					(each) => each.type === (typeof type === "string" ? type : undefined),
				);

				if (form === undefined) {
					return show(
						context,
						missing("This action has no form of that kind."),
					);
				}

				const values = Object.fromEntries(
					[...data].flatMap(([key, value]) =>
						typeof value === "string" ? [[key, value] as const] : [],
					),
				);

				const asked = (outcome: Asked["outcome"]): Asked => ({
					action: action.name,
					type: form.type,
					values,
					outcome,
				});

				let input: unknown;

				try {
					input = inputOf(form, values);
				} catch {
					return show(context, {
						...actShell(
							system,
							asked({ status: "invalid", message: "The input is not JSON." }),
						),
						status: 400,
					});
				}

				let outcome: Asked["outcome"];

				try {
					const response = await ask(
						source,
						`/actions/${encodeURIComponent(action.name)}`,
						{
							method: "POST",
							headers: { "content-type": "application/json" },
							body: JSON.stringify({ input, dryRun: data.get("_dry") === "1" }),
							signal: AbortSignal.timeout(10_000),
						},
					);

					outcome = response.ok
						? decodeActionOutcome(await response.json())
						: { status: "unreachable" };
				} catch {
					outcome = { status: "unreachable" };
				}

				// What the action did is read before the page that tells of it.
				await refreshLive({ now: true });

				return show(
					context,
					actShell(systemOf(context.params.system) ?? system, asked(outcome)),
				);
			},

			async model(context) {
				const system = systemOf(context.params.system);

				return show(
					context,
					system === undefined
						? missing(`No system is named ${context.params.system}.`)
						: {
								system,
								view: "model",
								title: system.description.name,
								lede: "What the code declares: the commands it accepts, the events they store, and what reads them.",
								body: modelPage(system, false),
							},
				);
			},

			async lanes(context) {
				const system = systemOf(context.params.system);

				return show(
					context,
					system === undefined
						? missing(`No system is named ${context.params.system}.`)
						: {
								system,
								view: "model",
								title: system.description.name,
								lede: "The same model in lanes: commands and read models above, each aggregate's stream below.",
								body: modelPage(system, true),
							},
				);
			},

			async catalog(context) {
				const system = systemOf(context.params.system);

				return show(
					context,
					system === undefined
						? missing(`No system is named ${context.params.system}.`)
						: {
								system,
								view: "catalog",
								title: "Catalog",
								lede: "Every command and event with the fields it carries, and every read model with the operations it answers.",
								crumbs: [[system.description.name, to.model(system.slug)]],
								body: catalogPage(system),
							},
				);
			},

			async privacy(context) {
				const system = systemOf(context.params.system);

				return show(
					context,
					system === undefined
						? missing(`No system is named ${context.params.system}.`)
						: {
								system,
								view: "privacy",
								title: "Privacy map",
								lede: "What the system holds about people, whose it is, how it is protected and how long it is kept.",
								crumbs: [[system.description.name, to.model(system.slug)]],
								body: privacyPage(system),
							},
				);
			},

			async lifecycles(context) {
				const system = systemOf(context.params.system);

				return show(
					context,
					system === undefined
						? missing(`No system is named ${context.params.system}.`)
						: {
								system,
								view: "lifecycles",
								title: "Lifecycles",
								lede: "The framework's own state machines: what a stream, a subject, a consumer or a message moves through in any system built on it.",
								crumbs: [[system.description.name, to.model(system.slug)]],
								body: lifecyclesPage(system),
							},
				);
			},

			async aggregate(context) {
				const system = systemOf(context.params.system);

				const aggregate = system?.description.aggregates.find(
					(each) => each.type === context.params.aggregate,
				);

				return show(
					context,
					system === undefined || aggregate === undefined
						? missing(`No aggregate is named ${context.params.aggregate}.`)
						: {
								system,
								view: "aggregate",
								aggregate: aggregate.type,
								title: aggregate.type,
								lede: "One aggregate: its phases, and what its rules decide for each command in each of them.",
								crumbs: [[system.description.name, to.model(system.slug)]],
								body: aggregatePage(system, aggregate),
							},
				);
			},

			async log(context) {
				const system = systemOf(context.params.system);
				const recording = recordingOf(system, context.params.recording);

				return show(
					context,
					system === undefined || recording === undefined
						? missing("That recording is not in this bundle.")
						: {
								system,
								recording,
								view: "log",
								title: recording.recording.title ?? "Recording",
								lede: "What a run of the system stored, in the order it stored it.",
								crumbs: [[system.description.name, to.model(system.slug)]],
								body: logPage(system, recording),
							},
				);
			},

			async conversation(context) {
				const system = systemOf(context.params.system);
				const recording = recordingOf(system, context.params.recording);
				const id = context.params.conversation;

				return show(
					context,
					system === undefined ||
						recording === undefined ||
						!recording.events.some((event) => event.correlationId === id)
						? missing("That conversation is not in this recording.")
						: {
								system,
								recording,
								view: "log",
								title: `Conversation ${id.slice(0, 8)}`,
								lede: "Everything stored under one correlation id, from the command that started it.",
								crumbs: crumbsOf(system, recording),
								body: conversationPage(system, recording, id),
							},
				);
			},

			async stream(context) {
				const system = systemOf(context.params.system);
				const recording = recordingOf(system, context.params.recording);

				const stream = recording?.streams.find(
					(each) =>
						each.type === context.params.type && each.id === context.params.id,
				);

				return show(
					context,
					system === undefined ||
						recording === undefined ||
						stream === undefined
						? missing("That stream is not in this recording.")
						: {
								system,
								recording,
								view: "log",
								title: `${stream.type}/${stream.id}`,
								lede: "One stream, event by event, with the state each left behind.",
								crumbs: crumbsOf(system, recording),
								body: streamPage(system, recording, stream),
							},
				);
			},

			async subjects(context) {
				const system = systemOf(context.params.system);
				const recording = recordingOf(system, context.params.recording);

				return show(
					context,
					system === undefined || recording === undefined
						? missing("That recording is not in this bundle.")
						: {
								system,
								recording,
								view: "subjects",
								title: "Subjects",
								lede: "The people this run holds data about, and how each stands.",
								crumbs: crumbsOf(system, recording),
								body: subjectsPage(system, recording),
							},
				);
			},

			async subject(context) {
				const system = systemOf(context.params.system);
				const recording = recordingOf(system, context.params.recording);

				const subject = recording?.subjects.find(
					(each) => each.id === context.params.subject,
				);

				return show(
					context,
					system === undefined ||
						recording === undefined ||
						subject === undefined
						? missing("That subject is not in this recording.")
						: {
								system,
								recording,
								view: "subjects",
								title: `Subject ${subject.id}`,
								lede: "One person as the system holds them: every value about them, and everything done about them.",
								crumbs: [
									...crumbsOf(system, recording),
									["Subjects", to.subjects(system.slug, recording.slug)],
								],
								body: subjectPage(system, recording, subject),
							},
				);
			},

			async integrity(context) {
				const system = systemOf(context.params.system);
				const recording = recordingOf(system, context.params.recording);

				return show(
					context,
					system === undefined || recording === undefined
						? missing("That recording is not in this bundle.")
						: {
								system,
								recording,
								view: "integrity",
								title: "Integrity",
								lede: "What vouches that the log is as it was written: seals, verifications, and whatever changed it afterwards.",
								crumbs: crumbsOf(system, recording),
								body: integrityPage(system, recording),
							},
				);
			},

			async operations(context) {
				const system = systemOf(context.params.system);
				const recording = recordingOf(system, context.params.recording);

				return show(
					context,
					system === undefined || recording === undefined
						? missing("That recording is not in this bundle.")
						: {
								system,
								recording,
								view: "operations",
								title: "Operations",
								lede: "How the run went: who is behind the log, what was refused, and where the time goes.",
								crumbs: crumbsOf(system, recording),
								body: operationsPage(system, recording),
							},
				);
			},
		},
	});

const crumbsOf = (
	system: LoadedSystem,
	recording: LoadedRecording,
): ReadonlyArray<readonly [string, string]> => [
	[system.description.name, to.model(system.slug)],
	[
		recording.recording.title ?? `Recording ${recording.slug}`,
		to.log(system.slug, recording.slug),
	],
];

/** What one handing-over may weigh: it is parsed and held in memory. */
const MAX_OPEN_BYTES = 64 * 1024 * 1024;

function homeBody(inPage: boolean, refused?: string): RemixNode {
	return (
		<>
			{neverRead().map((url) => (
				<p class="note" key={url}>
					<b>{url}</b> was named to follow and has not answered. It is asked
					again whenever a page is.
				</p>
			))}
			<ul class="cards">
				{currentSystems().map((system) => (
					<li class="sheet" key={system.slug}>
						<h3>
							<a href={to.model(system.slug)}>{system.description.name}</a>
							{system.live === undefined ? null : (
								<span class="live-tag">
									<i class="live-dot" aria-hidden="true" />
									{system.live.reachable ? "running" : "unreachable"}
								</span>
							)}
							{system.opened === true ? (
								<span class="live-tag">opened here</span>
							) : null}
						</h3>
						<p class="note">
							{system.description.commands.length} commands,{" "}
							{system.description.aggregates.length} aggregates,{" "}
							{system.description.personalData.length} personal fields.
						</p>
						<ul class="rail-list" style="gap:4px">
							{system.recordings.map((recording) => (
								<li key={recording.slug}>
									<a
										class="chip"
										href={to.log(system.slug, recording.slug)}
										style="display:inline-flex"
									>
										{recording.recording.title ?? `Recording ${recording.slug}`}{" "}
										· {recording.events.length} events
									</a>
								</li>
							))}
						</ul>
					</li>
				))}
			</ul>
			{isStatic() ? null : (
				<form
					class="open-sheet"
					method="post"
					action={to.open()}
					enctype="multipart/form-data"
					data-drop
				>
					<h3>
						<label for="open-bundle">Open a system of your own</label>
					</h3>
					<p class="note">
						A bundle, or a description with its recordings, as the JSON an
						export writes.{" "}
						{inPage
							? "This page reads it and keeps it in memory until it is closed or loaded again: nothing is written, and nothing leaves the browser."
							: "This inspector's own server reads it and keeps it in memory until it stops: nothing is written, nothing is sent on."}
					</p>
					{refused === undefined ? null : (
						<p class="open-refused" role="alert">
							<b>Not opened.</b> {refused}
						</p>
					)}
					<div class="open-row">
						<input
							id="open-bundle"
							name="bundle"
							type="file"
							accept=".json,application/json"
							multiple
							required
						/>
						<button class="btn" type="submit">
							Open
						</button>
						<span class="open-hint" hidden>
							or drop the files anywhere on this panel
						</span>
					</div>
				</form>
			)}
		</>
	);
}
