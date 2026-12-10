import { readFileSync, readdirSync } from "node:fs";
import * as path from "node:path";
import {
	type ActionDescription,
	type Bundle,
	type RecordedConsumer,
	type RecordedDispatch,
	type RecordedEvent,
	type RecordedIntegrity,
	type RecordedLifecycle,
	type RecordedMessage,
	type RecordedPrivacy,
	type RecordedSpan,
	type Recording,
	type RecordingEntry,
	type SystemDescription,
	decodeBundle,
} from "./inspect.ts";

/** Where the bundles are read from: every `*.json` in the directory. */
export const dataDir =
	process.env.INSPECT_DATA ?? path.resolve(import.meta.dirname, "../data");

/** Where a followed system stood when it was last read. */
export interface LiveState {
	/** Changes whenever anything in the recording does. */
	readonly revision: string;
	readonly events: number;
	readonly tip: number;
	/** False when the last read failed: what is shown is the read before it. */
	readonly reachable: boolean;
	/** What the system lets an inspector do; nothing, for one that is only read. */
	readonly actions: ReadonlyArray<ActionDescription>;
}

export interface LoadedSystem {
	/** Set when the system is read from a running one, not from a file. */
	readonly live?: LiveState | undefined;
	/** Set when it was opened from a page: held in memory, not in a file. */
	readonly opened?: boolean | undefined;
	readonly slug: string;
	readonly description: SystemDescription;
	readonly recordings: ReadonlyArray<LoadedRecording>;
}

/** A recording with what every page asks of it, worked out once. */
export interface LoadedRecording {
	/** Its place in the bundle, from 1: the URL's segment. */
	readonly slug: string;
	readonly recording: Recording;
	readonly events: ReadonlyArray<RecordedEvent>;
	readonly dispatches: ReadonlyArray<RecordedDispatch>;
	readonly privacy: ReadonlyArray<RecordedPrivacy>;
	readonly lifecycle: ReadonlyArray<RecordedLifecycle>;
	readonly integrity: ReadonlyArray<RecordedIntegrity>;
	readonly consumers: ReadonlyArray<RecordedConsumer>;
	readonly messages: ReadonlyArray<RecordedMessage>;
	readonly spans: ReadonlyArray<RecordedSpan>;
	/** The last position in the log. */
	readonly tip: number;
	/**
	 * A time as this recording's pages show it: to the millisecond when the
	 * whole run is one day, with its date when the run spans several.
	 */
	readonly stamp: (iso: string) => string;
	readonly streams: ReadonlyArray<StreamSummary>;
	readonly subjects: ReadonlyArray<SubjectSummary>;
}

export interface StreamSummary {
	readonly type: string;
	readonly id: string;
	readonly events: ReadonlyArray<RecordedEvent>;
	readonly standing: "live" | "archived" | "tombstoned";
}

export interface SubjectSummary {
	readonly id: string;
	readonly status: "active" | "restricted" | "forgotten";
	readonly held: boolean;
	readonly events: ReadonlyArray<RecordedEvent>;
	readonly operations: ReadonlyArray<RecordedPrivacy>;
}

/** The framework's own streams, which hold markers and no domain event. */
export const isMarkerStream = (aggregateType: string): boolean =>
	aggregateType.startsWith("$");

const of = <Kind extends RecordingEntry["kind"]>(
	recording: Recording,
	kind: Kind,
) =>
	recording.entries.filter(
		(entry): entry is Extract<RecordingEntry, { kind: Kind }> =>
			entry.kind === kind,
	);

const statusOf = (
	operations: ReadonlyArray<RecordedPrivacy>,
): Pick<SubjectSummary, "status" | "held"> => {
	let status: SubjectSummary["status"] = "active";
	let held = false;

	for (const each of operations) {
		if (each.op === "restrict") status = "restricted";

		if (each.op === "lift-restriction" && status === "restricted") {
			status = "active";
		}

		if (each.op === "forget" || each.op === "key-destroyed") {
			status = "forgotten";
		}

		if (each.op === "place-hold") held = true;

		if (each.op === "release-hold") held = false;
	}

	return { status, held };
};

const loadRecording = (
	recording: Recording,
	index: number,
): LoadedRecording => {
	const events = of(recording, "event").toSorted(
		(a, b) => a.position - b.position,
	);

	const privacy = of(recording, "privacy");
	const lifecycle = of(recording, "lifecycle");
	const integrity = of(recording, "integrity");
	const consumers = of(recording, "consumer");
	const streams = new Map<string, Array<RecordedEvent>>();

	for (const event of events) {
		if (isMarkerStream(event.aggregateType)) continue;

		const key = `${event.aggregateType}\u0000${event.aggregateId}`;
		const list = streams.get(key) ?? [];

		list.push(event);
		streams.set(key, list);
	}

	const tombstoned = new Set(
		lifecycle
			.filter((entry) => entry.op === "tombstone")
			.map((entry) => `${entry.aggregateType}\u0000${entry.aggregateId}`),
	);

	const subjectIds = new Set([
		...events.flatMap((event) => event.subjects ?? []),
		...privacy.map((entry) => entry.subject),
	]);

	return {
		slug: String(index + 1),
		recording,
		events,
		dispatches: of(recording, "dispatch"),
		privacy,
		lifecycle,
		integrity,
		consumers,
		messages: of(recording, "message"),
		spans: of(recording, "span"),
		stamp:
			new Set(
				[...events, ...privacy, ...lifecycle, ...integrity].map((entry) =>
					entry.at.slice(0, 10),
				),
			).size > 1
				? (iso) => `${iso.slice(0, 10)} ${iso.slice(11, 19)}`
				: clock,
		// The last position anything in the recording speaks of: a deleted
		// stream's events are gone, but a consumer may have read them.
		tip: Math.max(
			0,
			...events.map((event) => event.position),
			...consumers.map((consumer) => consumer.position),
			...integrity.map((entry) => entry.through),
		),
		streams: [
			...[...streams].map(([key, list]): StreamSummary => {
				const [type = "", id = ""] = key.split("\u0000");

				return {
					type,
					id,
					events: list,
					standing: list.every((event) => event.archived === true)
						? "archived"
						: "live",
				};
			}),
			...[...tombstoned]
				.filter((key) => !streams.has(key))
				.map((key): StreamSummary => {
					const [type = "", id = ""] = key.split("\u0000");

					return { type, id, events: [], standing: "tombstoned" };
				}),
		],
		subjects: [...subjectIds].toSorted().map((id): SubjectSummary => {
			const operations = privacy.filter((entry) => entry.subject === id);

			return {
				id,
				...statusOf(operations),
				events: events.filter((event) => event.subjects?.includes(id)),
				operations,
			};
		}),
	};
};

export const loadSystem = (bundle: Bundle): LoadedSystem => ({
	slug: bundle.description.name,
	description: bundle.description,
	recordings: bundle.recordings.map(loadRecording),
});

/** Every bundle in a directory, decoded: a file that is not one fails here. */
export const loadSystems = (
	directory: string = dataDir,
): ReadonlyArray<LoadedSystem> =>
	readdirSync(directory)
		.filter((file) => file.endsWith(".json"))
		.toSorted()
		.map((file) =>
			loadSystem(
				decodeBundle(
					JSON.parse(readFileSync(path.join(directory, file), "utf8")),
				),
			),
		);

/** How a time reads beside others of the same run: to the millisecond. */
export const clock = (iso: string): string => iso.slice(11, 23);

/** A long id, short enough for a column and still telling its neighbours apart. */
export const short = (id: string): string =>
	id.length > 12 ? `${id.slice(0, 8)}` : id;

/** A duration as a reader counts it. */
export const duration = (ms: number): string =>
	ms >= 1000
		? `${(ms / 1000).toFixed(2)} s`
		: ms >= 10
			? `${ms.toFixed(0)} ms`
			: `${ms.toFixed(2)} ms`;
