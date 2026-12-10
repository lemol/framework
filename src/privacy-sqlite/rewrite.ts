import {
	AllowRestricted,
	type BatchProtection,
	type BatchStatement,
	type DataError,
	type PersonalSubject,
	type Projection,
	type RewriteResult,
	type StoredEvent,
	type SyncPayloadTransform,
	type SyncProtection,
	eventPayloadContext,
	isForgotten,
	rewriteRunName,
	storageError,
	subjectForgotten,
	subjectsOfEvent,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	eventSubjectsTableName,
	hasEventSubjectsTable,
	hasEventSubjectsTableAsync,
	subjectIndexStatements,
} from "@lemol/framework/eventstore-sqlite";
import {
	type SqliteRewriteAnswer,
	type SqliteRewriteTables,
	rewriteSqliteAsyncEventsWith,
	rewriteSqliteEventsWith,
} from "@lemol/framework/eventstore-sqlite/rewrite";
import {
	BatchSubjectKeys,
	type RewriteDeclarations,
	SubjectKeys,
	declaredLocations,
	declaresEventFields,
	redactPayload,
	setLocationsAside,
	splitProtected,
} from "@lemol/framework/privacy";
import { Clock, Effect, Option, type Schema } from "effect";

/**
 * Rewriting stored payloads for privacy on SQLite, synchronous and
 * asynchronous, D1 among the latter: adopting a protection over a log
 * written before it, and redacting a value that should never have been
 * stored. Both are `rewriteEvents`, so each change is on the record and a
 * stopped run resumes.
 *
 * A subpath of its own, beside `eventstore-sqlite/rewrite`, whose record's
 * hash is the integrity module's.
 *
 * @module privacy-sqlite/rewrite
 */

/** What a rewrite of a source's events is given beyond the source. */
export interface SqlitePrivacyRewriteOptions extends SqliteRewriteTables {
	/** Why: kept in each record. It names the request, never the person. */
	readonly reason: string;
	/** By whom: kept in each record. */
	readonly actor: string;
	/** See `RewriteEventsOptions.run`. */
	readonly run?: string | undefined;
	/** See `RewriteEventsOptions.batchSize`. */
	readonly batchSize?: number | undefined;
	/** See `RewriteEventsOptions.projections`. */
	readonly projections?: ReadonlyArray<Projection<any, any>> | undefined;
	/** See `RewriteEventsOptions.snapshots`. */
	readonly snapshots?: Readonly<Record<string, string>> | undefined;
}

/** A source whose stored events adopt the protection it now states. */
export interface AdoptableSource<P> {
	readonly aggregateType: string;
	readonly events: Schema.Codec<any, Schema.Json>;
	readonly subject?: PersonalSubject | undefined;
	readonly protect: P;
}

export interface AdoptProtectionResult extends RewriteResult {
	/**
	 * Events of a type that declares fields whose stored payload holds none
	 * at a place the declarations name, or names no subject to seal under:
	 * left as they were. Only those this start of the run read.
	 */
	readonly left: ReadonlyArray<string>;
}

/** What adopting needs of one event, whichever face seals it. */
type Seal<R> = (
	payload: Schema.Json,
	event: StoredEvent,
) => Effect.Effect<
	{
		readonly payload: Schema.Json;
		readonly statements: ReadonlyArray<BatchStatement>;
	},
	DataError,
	R
>;

/** Whether a subject's key is gone: destroyed, or past its end. */
const goneSubjects = (
	subjects: ReadonlyArray<string>,
): Effect.Effect<ReadonlySet<string>, DataError, SubjectKeys> =>
	Effect.gen(function* () {
		const keys = yield* SubjectKeys;
		const now = yield* Clock.currentTimeMillis;
		const gone = new Set<string>();

		for (const subject of new Set(subjects)) {
			const status = yield* keys.status(subject);

			if (
				status.state === "destroyed" ||
				(status.state === "active" &&
					status.expiresAt !== undefined &&
					status.expiresAt <= now)
			) {
				gone.add(subject);
			}
		}

		return gone;
	});

/**
 * One event's adoption: its declared fields sealed by the protection as a
 * new event's are, under the event's own schema version, and its rows in
 * the subject index. A field of a subject already forgotten is set aside
 * before sealing and written back as its erased value: there is no key to
 * seal it under, and minting one would bring the subject back.
 */
const adoptOne =
	<R>(
		source: AdoptableSource<unknown>,
		seal: Seal<R>,
		subjectsTable: string | undefined,
		left: Set<string>,
	) =>
	(
		event: StoredEvent,
	): Effect.Effect<
		SqliteRewriteAnswer | undefined,
		DataError,
		R | SubjectKeys
	> =>
		Effect.gen(function* () {
			const locations = declaredLocations(
				source,
				event.payload,
				event.aggregateId,
			);

			if (
				locations.length === 0 ||
				locations.some((location) => location.subject === undefined)
			) {
				if (declaresEventFields(source, event.eventType)) {
					left.add(event.eventId);
				}

				return undefined;
			}

			// A value a protection holds already stays as it is; only what is
			// in the clear is sealed.
			const { kept, clear, mixed } = splitProtected(event.payload, locations);

			if (mixed) left.add(event.eventId);

			const gone = yield* goneSubjects(
				clear.map((location) => location.subject!),
			);

			const erased = clear.filter((location) => gone.has(location.subject!));

			const aside = setLocationsAside(event.payload, [...erased, ...kept]);

			const sealed = yield* seal(aside.payload, event);

			const rows = subjectsOfEvent({
				events: source.events,
				subject: source.subject,
				eventType: event.eventType,
				payload: event.payload,
				aggregateId: event.aggregateId,
			}).filter((row) => !gone.has(row.subject));

			return {
				payload: aside.restore(sealed.payload),
				statements: [
					...sealed.statements,
					...(subjectsTable === undefined || rows.length === 0
						? []
						: subjectIndexStatements(
								subjectsTable,
								rows.map((row) => ({ eventId: event.eventId, ...row })),
							)),
				],
			};
		});

/**
 * Each subject's key prepared once for the whole run. The protection
 * prepares a key per event, and two events of one batch naming a subject
 * that has none yet would each prepare a key of their own, the second
 * refusing the batch. A key prepared once and committed stays the
 * subject's, and its statements, which make it only where it is missing and
 * check it is still the subject's, hold in every later batch.
 */
const preparedOnce = (keys: BatchSubjectKeys): BatchSubjectKeys => {
	const prepared = new Map<
		string,
		Effect.Success<ReturnType<BatchSubjectKeys["prepare"]>>
	>();

	return {
		prepare: (subject, options) => {
			const name = JSON.stringify([subject, options?.allowRestricted === true]);
			const known = prepared.get(name);

			if (known !== undefined) return Effect.succeed(known);

			return Effect.tap(keys.prepare(subject, options), (key) =>
				Effect.sync(() => {
					prepared.set(name, key);
				}),
			);
		},
	};
};

const forgottenBeside = (event: StoredEvent): DataError =>
	subjectForgotten(event.aggregateType, event.aggregateId, event.eventId);

const adoptRunOptions = (
	source: AdoptableSource<unknown>,
	options: SqlitePrivacyRewriteOptions,
) => ({
	...options,
	select: { source: { aggregateType: source.aggregateType } },
});

/**
 * Seals the declared fields of every stored event of `source` in place, as
 * an event appended under its protection is sealed, and writes each event's
 * rows in the subject index, on a synchronous SQLite: see `rewriteEvents`.
 *
 * Each event keeps its schema version and is never upcast: a declared field
 * is looked for where the current declarations name it, in the payload as it
 * was stored. An event holding none there is left and reported in `left`.
 * A value a protection already holds was written protected, or adopted it
 * already, and is not sealed again; the event's fields still in the clear,
 * declared after protection was on, are sealed beside it. A key holding
 * both, such as an array partly sealed, is left whole and its event
 * reported in `left`. A restricted subject's fields
 * are sealed too: sealing is how they are kept, not a use of them.
 *
 * Started again under the same `reason` (or `run`), it resumes where it
 * stopped. The source's snapshots, written in the clear, go when named in
 * `snapshots`.
 */
export const adoptSqliteProtection = <S>(
	source: AdoptableSource<SyncProtection<any, S>>,
	options: SqlitePrivacyRewriteOptions,
): Effect.Effect<
	AdoptProtectionResult,
	DataError,
	SqliteDatabase | SubjectKeys | S
> =>
	Effect.gen(function* () {
		const db = yield* SqliteDatabase;
		const transform: SyncPayloadTransform = yield* source.protect.bind({
			aggregateType: source.aggregateType,
			events: source.events,
			subject: source.subject,
		}).syncTransform;

		const subjectsTable = eventSubjectsTableName(
			options.eventsTable ?? "events",
		);

		const indexed = yield* Effect.try({
			try: () => hasEventSubjectsTable(db, subjectsTable),
			catch: (error) => storageError("Failed to read the subject index", error),
		});

		// A batch a guard refused is read again: a set reports each event once.
		const left = new Set<string>();

		const seal: Seal<never> = (payload, event) =>
			Effect.try({
				try: () => transform.encode(payload, eventPayloadContext(event)),
				catch: (error) => error as DataError,
			}).pipe(
				Effect.flatMap((encoded) =>
					isForgotten(encoded)
						? Effect.fail(forgottenBeside(event))
						: Effect.succeed({ payload: encoded, statements: [] }),
				),
				Effect.provideService(AllowRestricted, true),
			);

		const result = yield* rewriteSqliteEventsWith({
			...adoptRunOptions(source, options),
			transform: adoptOne(
				source,
				seal,
				indexed ? subjectsTable : undefined,
				left,
			),
		});

		return { ...result, left: [...left] };
	});

/**
 * `adoptSqliteProtection` on D1 and every asynchronous SQLite: what the
 * protection prepares for each event (a key it mints, the guard that the
 * key still stands) goes in the batch that writes the event.
 */
export const adoptSqliteAsyncProtection = <B>(
	source: AdoptableSource<BatchProtection<any, B>>,
	options: SqlitePrivacyRewriteOptions,
): Effect.Effect<
	AdoptProtectionResult,
	DataError,
	SqliteAsyncDatabase | SubjectKeys | B
> =>
	Effect.gen(function* () {
		const db = yield* SqliteAsyncDatabase;
		const build = source.protect.bind({
			aggregateType: source.aggregateType,
			events: source.events,
			subject: source.subject,
		}).batchTransform;

		const batchKeys = yield* Effect.serviceOption(BatchSubjectKeys);

		const transform = Option.isSome(batchKeys)
			? yield* Effect.provideService(
					build,
					BatchSubjectKeys,
					preparedOnce(batchKeys.value),
				)
			: yield* build;

		const subjectsTable = eventSubjectsTableName(
			options.eventsTable ?? "events",
		);

		const indexed = yield* Effect.tryPromise({
			try: () => hasEventSubjectsTableAsync(db, subjectsTable),
			catch: (error) => storageError("Failed to read the subject index", error),
		});

		// A batch a guard refused is read again: a set reports each event once.
		const left = new Set<string>();

		const seal: Seal<never> = (payload, event) =>
			transform.encode(payload, eventPayloadContext(event)).pipe(
				Effect.flatMap((encoded) =>
					isForgotten(encoded)
						? Effect.fail(forgottenBeside(event))
						: Effect.succeed({
								payload: encoded.payload,
								statements: encoded.statements ?? [],
							}),
				),
				Effect.provideService(AllowRestricted, true),
			);

		const result = yield* rewriteSqliteAsyncEventsWith({
			...adoptRunOptions(source, options),
			transform: adoptOne(
				source,
				seal,
				indexed ? subjectsTable : undefined,
				left,
			),
		});

		return { ...result, left: [...left] };
	});

/** What redacting is given beyond the event and its paths. */
export interface SqliteRedactOptions extends SqlitePrivacyRewriteOptions {
	/**
	 * Every source that writes to the log: the event's own states what each
	 * declared path reads as once erased. A path it does not declare reads as
	 * `null`.
	 */
	readonly sources: ReadonlyArray<
		RewriteDeclarations & { readonly aggregateType: string }
	>;
}

const redactRunOptions = (
	eventId: string,
	paths: ReadonlyArray<string>,
	options: SqliteRedactOptions,
) => {
	const select = { eventIds: [eventId] };

	return {
		...options,
		select,
		// The paths are in the name, so a second redaction of the same event,
		// for the same reason, is not taken for the first one resumed.
		run:
			options.run ??
			rewriteRunName({
				select,
				reason: JSON.stringify([options.reason, paths.toSorted()]),
			}),
		transform: (event: StoredEvent) => {
			const source = options.sources.find(
				(each) => each.aggregateType === event.aggregateType,
			);

			if (source === undefined) {
				return Effect.fail(
					storageError(
						`No source registered for aggregate type ${event.aggregateType}: its declared erased values are unknown`,
						undefined,
					) as DataError,
				);
			}

			const redacted = redactPayload(
				source,
				event.eventType,
				event.payload,
				paths,
			);

			return "_tag" in redacted
				? Effect.fail(redacted as DataError)
				: Effect.succeed<SqliteRewriteAnswer>({ payload: redacted.payload });
		},
	};
};

const missingEvent = (eventId: string): DataError =>
	storageError(`No event ${eventId} to redact`, undefined);

/**
 * Replaces each of `paths` in one stored event with its declared erased
 * value, or `null` where its source declares nothing there, on a
 * synchronous SQLite: see `rewriteEvents`. Its position, version, type and
 * every other event are left as they were, and the change is recorded.
 */
export const redactSqliteEvent = (
	eventId: string,
	paths: ReadonlyArray<string>,
	options: SqliteRedactOptions,
): Effect.Effect<RewriteResult, DataError, SqliteDatabase> =>
	Effect.gen(function* () {
		const db = yield* SqliteDatabase;
		const events = options.eventsTable ?? "events";

		const found = yield* Effect.try({
			try: () =>
				db.get(`SELECT 1 AS found FROM ${events} WHERE event_id = ?`, eventId),
			catch: (error) => storageError(`Failed to read event ${eventId}`, error),
		});

		if (found == null) return yield* Effect.fail(missingEvent(eventId));

		return yield* rewriteSqliteEventsWith(
			redactRunOptions(eventId, paths, options),
		);
	});

/** `redactSqliteEvent` on D1 and every asynchronous SQLite. */
export const redactSqliteAsyncEvent = (
	eventId: string,
	paths: ReadonlyArray<string>,
	options: SqliteRedactOptions,
): Effect.Effect<RewriteResult, DataError, SqliteAsyncDatabase> =>
	Effect.gen(function* () {
		const db = yield* SqliteAsyncDatabase;
		const events = options.eventsTable ?? "events";

		const found = yield* Effect.tryPromise({
			try: () =>
				db.get(`SELECT 1 AS found FROM ${events} WHERE event_id = ?`, eventId),
			catch: (error) => storageError(`Failed to read event ${eventId}`, error),
		});

		if (found == null) return yield* Effect.fail(missingEvent(eventId));

		return yield* rewriteSqliteAsyncEventsWith(
			redactRunOptions(eventId, paths, options),
		);
	});
