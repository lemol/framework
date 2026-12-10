import {
	AllowRestricted,
	type BatchProtection,
	type BatchStatement,
	type DataError,
	type Projection,
	type RewriteResult,
	type StoredEvent,
	type SyncPayloadTransform,
	type SyncProtection,
	eventPayloadContext,
	isForgotten,
	isOnHold,
	onHold,
	storageError,
	subjectForgotten,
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
	type AdoptProtectionResult,
	type AdoptableSource,
	BatchSubjectKeys,
	type RewriteDeclarations,
	type SubjectKeys,
	adoptStoredEvent,
	keyGoneSubjects,
	redactRunName,
	redactStoredEvent,
} from "@lemol/framework/privacy";
import { Effect, Option, type Schema } from "effect";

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

export type { AdoptProtectionResult, AdoptableSource };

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

/**
 * One event's adoption (see `adoptStoredEvent`), with its rows in the
 * subject index as statements of the same commit.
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
		Effect.map(
			adoptStoredEvent(source, event, {
				gone: keyGoneSubjects,
				seal: (payload) => seal(payload, event),
				left,
			}),
			(adopted) =>
				adopted === undefined
					? undefined
					: {
							payload: adopted.payload,
							statements: [
								...adopted.sealed.statements,
								...(subjectsTable === undefined || adopted.subjects.length === 0
									? []
									: subjectIndexStatements(
											subjectsTable,
											adopted.subjects.map((row) => ({
												eventId: event.eventId,
												...row,
											})),
										)),
							],
						},
		);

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
	/** The retention holds table; `retention_holds` by default. */
	readonly holdsTable?: string | undefined;
}

/** Reads one row, or none, from whichever SQLite the redaction runs on. */
type ReadOne = (
	sql: string,
	params: ReadonlyArray<string>,
) => Effect.Effect<{ readonly reason?: string } | undefined, DataError>;

const quoted = (name: string): string => `"${name.replaceAll('"', '""')}"`;

/**
 * The holds standing over one event: its aggregate's hold, a subject hold
 * over the aggregate's id, or one over anyone the subject index names in
 * it. Answers the query's condition and its parameters, or nothing while
 * the holds table is missing.
 */
const holdCondition = (
	read: ReadOne,
	options: SqliteRedactOptions,
	eventId: string,
	aggregateType: string,
	aggregateId: string,
): Effect.Effect<
	| {
			readonly holds: string;
			readonly where: string;
			readonly params: ReadonlyArray<string>;
	  }
	| undefined,
	DataError
> =>
	Effect.gen(function* () {
		const holdsName = options.holdsTable ?? "retention_holds";
		const subjects = eventSubjectsTableName(options.eventsTable ?? "events");
		const master = `SELECT name AS reason FROM sqlite_master WHERE type = 'table' AND name = ?`;

		if ((yield* read(master, [holdsName])) === undefined) return undefined;

		const indexed = (yield* read(master, [subjects])) !== undefined;
		const holds = quoted(holdsName);

		return {
			holds,
			where: `h.subject = ? OR (h.aggregate_type = ? AND h.aggregate_id = ?)${
				indexed
					? ` OR h.subject IN (SELECT subject FROM ${subjects} WHERE event_id = ?)`
					: ""
			}`,
			params: indexed
				? [aggregateId, aggregateType, aggregateId, eventId]
				: [aggregateId, aggregateType, aggregateId],
		};
	});

/**
 * Fails with `OnHold` while a hold stands over the event, and otherwise
 * answers the statement that fails the batch should one be placed before it
 * commits: a batch holds no read, so the check rides in it, and the batch
 * writes nothing while a hold row exists.
 */
const refuseHeldSqlite = (
	read: ReadOne,
	options: SqliteRedactOptions,
	event: StoredEvent,
): Effect.Effect<ReadonlyArray<BatchStatement>, DataError> =>
	Effect.gen(function* () {
		const condition = yield* holdCondition(
			read,
			options,
			event.eventId,
			event.aggregateType,
			event.aggregateId,
		);

		if (condition === undefined) return [];

		const hold = yield* read(
			`SELECT h.reason AS reason FROM ${condition.holds} AS h WHERE ${condition.where} LIMIT 1`,
			condition.params,
		);

		if (hold?.reason !== undefined) {
			return yield* Effect.fail(
				onHold({
					aggregate: [event.aggregateType, event.aggregateId],
					reason: hold.reason,
				}),
			);
		}

		return [
			{
				sql: `INSERT INTO ${condition.holds} (subject, aggregate_type, aggregate_id, reason, actor, placed_at) SELECT NULL, NULL, NULL, NULL, NULL, NULL WHERE EXISTS (SELECT 1 FROM ${condition.holds} AS h WHERE ${condition.where})`,
				params: condition.params,
			},
		];
	});

/**
 * A batch the hold guard failed wrote nothing: read the event's holds again,
 * and answer `OnHold` in place of the guard's constraint failure.
 */
const heldAfterRace = (
	read: ReadOne,
	options: SqliteRedactOptions,
	eventId: string,
	error: DataError,
): Effect.Effect<never, DataError> =>
	Effect.gen(function* () {
		if (isOnHold(error)) return yield* Effect.fail(error);

		const events = options.eventsTable ?? "events";

		const row = (yield* read(
			`SELECT aggregate_type || char(0) || aggregate_id AS reason FROM ${events} WHERE event_id = ?`,
			[eventId],
		).pipe(Effect.orElseSucceed(() => undefined))) as
			| { readonly reason?: string }
			| undefined;

		const [aggregateType, aggregateId] = row?.reason?.split("\u0000") ?? [];

		if (aggregateType === undefined || aggregateId === undefined) {
			return yield* Effect.fail(error);
		}

		const condition = yield* holdCondition(
			read,
			options,
			eventId,
			aggregateType,
			aggregateId,
		).pipe(Effect.orElseSucceed(() => undefined));

		if (condition === undefined) return yield* Effect.fail(error);

		const hold = yield* read(
			`SELECT h.reason AS reason FROM ${condition.holds} AS h WHERE ${condition.where} LIMIT 1`,
			condition.params,
		).pipe(Effect.orElseSucceed(() => undefined));

		if (hold?.reason === undefined) return yield* Effect.fail(error);

		return yield* Effect.fail(
			onHold({ aggregate: [aggregateType, aggregateId], reason: hold.reason }),
		);
	});

const redactRunOptions = (
	eventId: string,
	paths: ReadonlyArray<string>,
	options: SqliteRedactOptions,
	read: ReadOne,
) => ({
	...options,
	select: { eventIds: [eventId] },
	run: options.run ?? redactRunName(eventId, paths, options.reason),
	transform: (event: StoredEvent) =>
		Effect.flatMap(refuseHeldSqlite(read, options, event), (statements) =>
			Effect.map(
				redactStoredEvent(options.sources, event, paths),
				(payload): SqliteRewriteAnswer => ({ payload, statements }),
			),
		),
});

const missingEvent = (eventId: string): DataError =>
	storageError(`No event ${eventId} to redact`, undefined);

/**
 * Replaces each of `paths` in one stored event with its declared erased
 * value, or `null` where its source declares nothing there, on a
 * synchronous SQLite: see `rewriteEvents`. Its position, version, type and
 * every other event are left as they were, and the change is recorded.
 * While a hold stands over the event's aggregate or anyone it names, it
 * changes nothing and fails with `OnHold`.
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

		const read: ReadOne = (sql, params) =>
			Effect.try({
				try: () =>
					(db.get(sql, ...params) as { readonly reason?: string } | null) ??
					undefined,
				catch: (error) => storageError("Failed to read the holds", error),
			});

		return yield* rewriteSqliteEventsWith(
			redactRunOptions(eventId, paths, options, read),
		).pipe(
			Effect.catch((error) => heldAfterRace(read, options, eventId, error)),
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

		const read: ReadOne = (sql, params) =>
			Effect.tryPromise({
				try: async () =>
					(await db.get<{ readonly reason?: string }>(sql, ...params)) ??
					undefined,
				catch: (error) => storageError("Failed to read the holds", error),
			});

		return yield* rewriteSqliteAsyncEventsWith(
			redactRunOptions(eventId, paths, options, read),
		).pipe(
			Effect.catch((error) => heldAfterRace(read, options, eventId, error)),
		);
	});
