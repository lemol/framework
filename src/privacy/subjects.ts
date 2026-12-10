import type {
	DataError,
	PersonalSubject,
	Projection,
	ReadMetadata,
} from "@lemol/framework/core";
import {
	personalFields,
	selectSubjectPaths,
	serializationError,
} from "@lemol/framework/core";
import { Effect, Schema } from "effect";

/**
 * The subject index answers what the log holds about one subject: which
 * events, which aggregates, which ranges, and one JSON document to hand
 * over (GDPR Art. 15 and 20; CCPA's right to know). One row per event and
 * subject is written with each event; these read it back.
 *
 * @module privacy/subjects
 */

/** Whether to also count what the subject did, not only what names them. */
export interface SubjectQueryOptions {
	/**
	 * Include events whose `actor` is the subject: what a person did is also
	 * data about them. Off by default; an actor-only event carries no paths.
	 */
	readonly actedAs?: boolean | undefined;
}

export interface SubjectExportOptions extends SubjectQueryOptions {
	/**
	 * Hand over the whole decoded event instead of the subject's own fields.
	 * Off by default, so one subject's export never carries another's
	 * (GDPR Art. 15(4)).
	 */
	readonly full?: boolean | undefined;
}

export interface SubjectsInRange extends SubjectQueryOptions {
	readonly from: number;
	readonly to: number;
}

/** One of the subject's events, in log order, decoded. */
export interface SubjectEventRecord {
	readonly eventId: string;
	readonly globalSeq: number;
	readonly type: string;
	/** The instant the event happened at, as ISO. */
	readonly at: string;
	readonly aggregate: readonly [string, string];
	readonly metadata: ReadMetadata;
	/**
	 * The declared paths that are this subject's, computed from the current
	 * declarations over the decoded event. Empty for actor-only events.
	 */
	readonly paths: ReadonlyArray<string>;
	/**
	 * The event encoded back through its source's codec: JSON, with erased
	 * values where its key is gone.
	 */
	readonly event: Schema.Json;
	readonly erased: ReadonlyArray<string>;
}

/** One event as the export hands it over. */
export interface SubjectExportEvent {
	readonly type: string;
	readonly at: string;
	readonly aggregate: readonly [string, string];
	readonly data: Schema.Json;
}

/** Everything the log holds about one subject, in one JSON document. */
export interface SubjectReport {
	readonly subject: string;
	readonly exportedAt: string;
	readonly events: ReadonlyArray<SubjectExportEvent>;
	/** What each read model with an `export` holds of the subject, by name. */
	readonly readModels: Record<string, unknown>;
	/**
	 * Read models over sources with declared fields and no `export`: what
	 * they hold is not in this document, by name.
	 */
	readonly notCovered: ReadonlyArray<string>;
}

/**
 * The decoded event back in JSON, through its source's codec — the form the
 * export hands over. A decoded value is not JSON: a `Date` stays a `Date`
 * through the codec and a `BigInt` cannot cross `JSON.stringify` at all. An
 * unencodable value is a storage fault, not a defect.
 */
export const encodeExportEvent = (
	codec: Schema.Codec<any, Schema.Json>,
	event: unknown,
	eventId: string,
): Effect.Effect<Schema.Json, DataError> =>
	Effect.try({
		try: () => Schema.encodeSync(codec)(event) as Schema.Json,
		catch: (error) =>
			serializationError(
				`Failed to encode event ${eventId} for the subject export`,
				error,
			),
	});

/**
 * What `subjectEvents` hands to `exportSubject`: one row per event. The
 * record's event already crossed into JSON when it was read — encoded
 * through its source's codec, so a `Date` reads as its instant and a
 * `BigInt` as its digits — and the default hands over only the subject's
 * own paths.
 */
export const exportEventsOf = (
	records: ReadonlyArray<SubjectEventRecord>,
	full: boolean,
): ReadonlyArray<SubjectExportEvent> =>
	records.map((record) => ({
		type: record.type,
		at: record.at,
		aggregate: record.aggregate,
		data: full
			? structuredClone(record.event)
			: selectSubjectPaths(record.event, record.paths),
	}));

/**
 * The read models over sources with declared fields that state no `export`,
 * by name: what they hold of the subject is not in the document. A read
 * model over sources without declared fields holds no personal data either
 * way and is neither exported nor listed.
 */
export const notCoveredProjections = (options: {
	readonly projections: ReadonlyArray<Projection<any, any, any>>;
	readonly sources: ReadonlyArray<{
		readonly aggregateType: string;
		readonly events: Schema.Top;
		readonly subject?: PersonalSubject | undefined;
	}>;
}): ReadonlyArray<string> => {
	const declaredByType = new Map<string, boolean>();

	for (const source of options.sources) {
		if (declaredByType.has(source.aggregateType)) continue;

		declaredByType.set(
			source.aggregateType,
			personalFields(source.events, { subject: source.subject }).length > 0,
		);
	}

	const notCovered: Array<string> = [];

	for (const projection of options.projections) {
		if (projection.export !== undefined) continue;

		const holdsPersonal = projection.sources.some(
			(source) => declaredByType.get(source.aggregateType) === true,
		);

		if (holdsPersonal) notCovered.push(projection.name);
	}

	return notCovered;
};

/** The services the registered projections' `export` functions need. */
export type ProjectionExportServices<P> = P extends {
	readonly export?:
		| ((subject: string) => Effect.Effect<unknown, any, infer R>)
		| undefined;
}
	? R
	: never;

/** Everything the store holds about one subject, in one JSON document. */
export interface SubjectIndex<ExportServices = never> {
	/** The subject's events in log order, decoded, with the paths that are theirs. */
	readonly subjectEvents: (
		subject: string,
		options?: SubjectQueryOptions | undefined,
	) => Effect.Effect<ReadonlyArray<SubjectEventRecord>, DataError, never>;
	/** Every aggregate with an event of the subject, once, in log order. */
	readonly aggregatesOf: (
		subject: string,
		options?: SubjectQueryOptions | undefined,
	) => Effect.Effect<
		ReadonlyArray<readonly [string, string]>,
		DataError,
		never
	>;
	/** The subjects with data in a `global_seq` range, ordered, for the question a breach asks. */
	readonly subjectsIn: (
		range: SubjectsInRange,
	) => Effect.Effect<ReadonlyArray<string>, DataError, never>;
	/**
	 * One JSON document with the subject's events and what the read models
	 * hold. Needs what the projections' `export` functions need.
	 */
	readonly exportSubject: (
		subject: string,
		options?: SubjectExportOptions | undefined,
	) => Effect.Effect<SubjectReport, DataError, ExportServices>;
}
