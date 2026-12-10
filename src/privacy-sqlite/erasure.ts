import {
	type BatchStatement,
	type DataError,
	type Projection,
	type StoredEvent,
	applyProjection,
	constraintViolation,
	declaredPersonalFields,
	forgottenStream,
	isForgottenMarker,
	storageError,
	subjectsOfEvent,
	toSafeInteger,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	eventSubjectsTableName,
	makeEventSubjectsTableSql,
	runSqliteImmediateTransaction,
	subjectIndexStatements,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import {
	DEFAULT_LEDGER_TABLE,
	type Erasure,
	type ErasureLedgerEntry,
	type ErasureOptions,
	type ErasureRemainder,
	type ErasureRequest,
	type ErasureSource,
	type ErasureVerification,
	type ForgetOptions,
	type Forgotten,
	type SubjectKeyEvidence,
	SubjectKeyStore,
	SubjectKeys,
	erasureRequestOf,
	eventRemainder,
	forgottenMarker,
	inlineForgetFailed,
	reapplyReason,
	refuseUnprotectedSources,
	snapshotCodecs,
	snapshotRemainder,
	uncoveredIndex,
} from "@lemol/framework/privacy";
import {
	Cause,
	Clock,
	Context,
	Effect,
	Exit,
	Option,
	Result,
	type Schema,
} from "effect";
import { tableOf } from "./schema";

/**
 * Forgetting a subject on SQLite, in one transaction, and on D1, Durable
 * Objects and libSQL, in one batch.
 *
 * @module privacy-sqlite/erasure
 */

/** A snapshot table and the one aggregate type it holds snapshots of. */
export interface SqliteSnapshotTable {
	readonly aggregateType: string;
	readonly table: string;
}

export interface SqliteErasureOptions<P> extends ErasureOptions<P> {
	/** The events table; `events` by default. */
	readonly eventsTable?: string | undefined;
	/** The wrapped-key table; `subject_keys` by default. */
	readonly keysTable?: string | undefined;
	/**
	 * The snapshot tables to clear. A SQLite snapshot table holds one
	 * aggregate type's snapshots by id, so each is named with its type.
	 */
	readonly snapshots?: ReadonlyArray<SqliteSnapshotTable> | undefined;
}

/** The ledger of erasure requests: a subject's id and its dates. */
export const makeSqliteErasureLedgerSql = (
	table: string = DEFAULT_LEDGER_TABLE,
): ReadonlyArray<string> => [
	`CREATE TABLE IF NOT EXISTS ${tableOf(table)} (
		subject TEXT PRIMARY KEY,
		requested_at TEXT NOT NULL,
		forgotten_at TEXT
	)`,
	`CREATE INDEX IF NOT EXISTS ${tableOf(`${table}_open`)} ON ${tableOf(table)} (requested_at) WHERE forgotten_at IS NULL`,
];

/** Where an events table records that its subject index covers it. */
export const sqliteSubjectsCoverageTableName = (eventsTable = "events") =>
	`${eventsTable}_subjects_coverage`;

/** One row, once the subject index covers every event before it. */
export const makeSqliteSubjectsCoverageSql = (eventsTable = "events") =>
	`CREATE TABLE IF NOT EXISTS ${sqliteSubjectsCoverageTableName(eventsTable)} (
		covered INTEGER PRIMARY KEY CHECK (covered = 1),
		covered_at TEXT NOT NULL
	)`;

interface InstallOptions {
	/** Every source that writes to the log, as the erasure is given them. */
	readonly sources: ReadonlyArray<ErasureSource>;
	readonly eventsTable?: string | undefined;
	readonly ledgerTable?: string | undefined;
}

const BACKFILL_PAGE = 500;

const declares = (source: ErasureSource): boolean => {
	try {
		return (
			declaredPersonalFields(source.events, { subject: source.subject })
				.length > 0
		);
	} catch {
		return false;
	}
};

interface UnindexedRow {
	readonly global_seq: number | bigint;
	readonly event_id: string;
	readonly aggregate_id: string;
	readonly event_type: string;
	readonly payload: string;
}

const installStatements = (options: InstallOptions) => {
	const eventsTable = options.eventsTable ?? "events";
	const subjectsTable = eventSubjectsTableName(eventsTable);
	const coverageTable = sqliteSubjectsCoverageTableName(eventsTable);

	return {
		subjectsTable,
		ddl: [
			makeEventSubjectsTableSql(eventsTable),
			makeSqliteSubjectsCoverageSql(eventsTable),
			...makeSqliteErasureLedgerSql(options.ledgerTable),
		],
		covered: `SELECT 1 AS found FROM ${coverageTable} LIMIT 1`,
		eventsPresent: `SELECT name FROM sqlite_master WHERE type = 'table' AND name = '${eventsTable.replaceAll("'", "''")}'`,
		maxSeq: `SELECT coalesce(max(global_seq), 0) AS seq FROM ${eventsTable}`,
		unindexed: `SELECT e.global_seq, e.event_id, e.aggregate_id, e.event_type, e.payload FROM ${eventsTable} AS e WHERE e.aggregate_type = ? AND e.global_seq > ? AND NOT EXISTS (SELECT 1 FROM ${subjectsTable} AS x WHERE x.event_id = e.event_id) ORDER BY e.global_seq LIMIT ${BACKFILL_PAGE}`,
		cover: (at: string): BatchStatement => ({
			sql: `INSERT OR IGNORE INTO ${coverageTable} (covered, covered_at) VALUES (1, ?)`,
			params: [at],
		}),
		indexRows: (source: ErasureSource, rows: ReadonlyArray<UnindexedRow>) =>
			subjectIndexStatements(
				subjectsTable,
				rows.flatMap((row) =>
					subjectsOfEvent({
						events: source.events,
						subject: source.subject,
						eventType: row.event_type,
						payload: JSON.parse(row.payload) as Schema.Json,
						aggregateId: row.aggregate_id,
					}).map((entry) => ({ eventId: row.event_id, ...entry })),
				),
			),
	};
};

/**
 * Creates the ledger and the subject index `forget` finds a subject's events
 * and snapshots by, if they are missing, and indexes every event written
 * before the index was, in one immediate transaction that holds every writer
 * off until the coverage is recorded. Later runs find it recorded and do
 * nothing more.
 */
export const installSqliteErasure = (
	options: InstallOptions,
): Effect.Effect<void, DataError, SqliteDatabase> =>
	Effect.flatMap(SqliteDatabase, (db) => {
		const statements = installStatements(options);

		return Effect.fromResult(
			runSqliteImmediateTransaction(db, () => {
				try {
					for (const ddl of statements.ddl) db.exec(ddl);

					if (db.get(statements.covered) != null) return Result.void;

					if (db.get(statements.eventsPresent) != null) {
						for (const source of options.sources.filter(declares)) {
							let after = 0;

							for (;;) {
								const rows = db.all(
									statements.unindexed,
									source.aggregateType,
									after,
								) as ReadonlyArray<UnindexedRow>;

								if (rows.length === 0) break;

								for (const statement of statements.indexRows(source, rows)) {
									db.run(statement.sql, ...(statement.params ?? []));
								}

								after = toSafeInteger(rows.at(-1)!.global_seq, "global_seq");
							}
						}
					}

					const cover = statements.cover(new Date().toISOString());

					db.run(cover.sql, ...(cover.params ?? []));

					return Result.void;
				} catch (error) {
					return Result.fail(
						storageError("Failed to install the erasure", error),
					);
				}
			}),
		);
	});

/**
 * `installSqliteErasure`, for a store reached asynchronously. A batch holds
 * no read, so writers are not held off: what is written while the index is
 * read is swept once more after the coverage is recorded, from where the
 * first reading began. A writer that looked for the index before it existed
 * and commits after that second sweep is the one gap left: run it before
 * writers start, or once more after, which changes nothing that is done.
 */
export const installSqliteAsyncErasure = (
	options: InstallOptions,
): Effect.Effect<void, DataError, SqliteAsyncDatabase> =>
	Effect.flatMap(SqliteAsyncDatabase, (db) =>
		Effect.tryPromise({
			try: async () => {
				const statements = installStatements(options);

				for (const ddl of statements.ddl) await db.exec(ddl);

				if ((await db.get(statements.covered)) != null) return;

				if ((await db.get(statements.eventsPresent)) == null) {
					await db.batch([statements.cover(new Date().toISOString())]);

					return;
				}

				const sweep = async (from: number) => {
					for (const source of options.sources.filter(declares)) {
						let after = from;

						for (;;) {
							const rows = await db.all<UnindexedRow>(
								statements.unindexed,
								source.aggregateType,
								after,
							);

							if (rows.length === 0) break;

							const batch = statements.indexRows(source, rows);

							if (batch.length > 0) await db.batch(batch);

							after = toSafeInteger(rows.at(-1)!.global_seq, "global_seq");
						}
					}
				};

				const start = toSafeInteger(
					(await db.get<{ readonly seq: number | bigint }>(statements.maxSeq))
						?.seq ?? 0,
					"global_seq",
				);

				await sweep(0);
				await db.batch([statements.cover(new Date().toISOString())]);
				await sweep(start);
			},
			catch: (error) => storageError("Failed to install the erasure", error),
		}),
	);

interface LedgerRow {
	readonly subject: string;
	readonly requested_at: string;
	readonly forgotten_at: string | null;
}

interface MarkerRow {
	readonly version: number | bigint;
	readonly event_type: string;
	readonly schema_version: number | bigint;
	readonly payload: string;
}

/** What the inline projections need, beside the database this service has. */
export type SqliteInlineProjectionServices<P> =
	P extends Projection<any, infer R, any> ? Exclude<R, SqliteDatabase> : never;

/** The dates the ledger is closed with: a replay's are the entry's own. */
interface LedgerDates {
	readonly requestedAt?: string | undefined;
	readonly forgottenAt?: string | undefined;
}

/**
 * Every statement of one `forget`, the same on either face: the key, the
 * marker, the snapshots and the ledger. The marker goes in with a plain
 * insert, so the stream's version guard refuses a second one, and the rest
 * of its transaction or batch with it.
 */
const makeStatements = <P>(options: SqliteErasureOptions<P>) => {
	const eventsTable = options.eventsTable ?? "events";
	const subjectsTable = eventSubjectsTableName(eventsTable);
	const coverageTable = sqliteSubjectsCoverageTableName(eventsTable);
	const keysTable = tableOf(options.keysTable);
	const ledgerTable = tableOf(options.ledgerTable ?? DEFAULT_LEDGER_TABLE);
	const snapshots = options.snapshots ?? [];

	const aggregatesOf = `SELECT e.aggregate_id FROM ${eventsTable} AS e JOIN ${subjectsTable} AS x ON x.event_id = e.event_id WHERE x.subject = ? AND e.aggregate_type = ?`;

	return {
		eventsTable,
		subjectsTable,
		ledgerTable,
		snapshots,
		covered: `SELECT 1 AS found FROM sqlite_master AS m WHERE m.type = 'table' AND m.name = '${coverageTable.replaceAll("'", "''")}' AND EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '${subjectsTable.replaceAll("'", "''")}')`,
		coverageRow: `SELECT 1 AS found FROM ${coverageTable} LIMIT 1`,
		markerRow: `SELECT version, event_type, schema_version, payload FROM ${eventsTable} WHERE aggregate_type = ? AND aggregate_id = ? ORDER BY version LIMIT 1`,
		destroyKey: (
			subject: string,
			at: string,
		): ReadonlyArray<BatchStatement> => [
			{
				sql: `INSERT INTO ${keysTable} (subject,version,key_id,wrapped_key,wrapped_by,created_at,destroyed_at) VALUES (?,1,?,NULL,'',?,?) ON CONFLICT(subject,version) DO NOTHING`,
				params: [subject, crypto.randomUUID(), at, at],
			},
			{
				sql: `UPDATE ${keysTable} SET wrapped_key = NULL, destroyed_at = ? WHERE subject = ? AND destroyed_at IS NULL`,
				params: [at, subject],
			},
		],
		marker: (
			eventId: string,
			subject: string,
			forget: ForgetOptions,
			at: string,
		): BatchStatement => ({
			sql: `INSERT INTO ${eventsTable} (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at) VALUES (?, ?, ?, 1, 'SubjectForgotten', 1, ?, ?, ?)`,
			params: [
				eventId,
				forgottenStream,
				subject,
				JSON.stringify(forgottenMarker(subject, forget)),
				JSON.stringify(markerMetadata(forget)),
				at,
			],
		}),
		deleteSnapshots: (subject: string): ReadonlyArray<BatchStatement> =>
			snapshots.map((snapshot) => ({
				sql: `DELETE FROM ${snapshot.table} WHERE aggregate_id IN (${aggregatesOf})`,
				params: [subject, snapshot.aggregateType],
			})),
		// The earlier date wins: a second forget keeps the first, and a
		// replay brings back the entry's own.
		closeRequest: (
			subject: string,
			at: string,
			dates: LedgerDates,
		): BatchStatement => ({
			sql: `INSERT INTO ${ledgerTable} (subject, requested_at, forgotten_at) VALUES (?, ?, ?) ON CONFLICT(subject) DO UPDATE SET requested_at = min(requested_at, excluded.requested_at), forgotten_at = CASE WHEN forgotten_at IS NULL THEN excluded.forgotten_at ELSE min(forgotten_at, excluded.forgotten_at) END`,
			params: [
				subject,
				dates.requestedAt ?? dates.forgottenAt ?? at,
				dates.forgottenAt ?? at,
			],
		}),
		openRequest: (subject: string, at: string): BatchStatement => ({
			sql: `INSERT INTO ${ledgerTable} (subject, requested_at) VALUES (?, ?) ON CONFLICT(subject) DO NOTHING`,
			params: [subject, at],
		}),
		readRequest: `SELECT subject, requested_at, forgotten_at FROM ${ledgerTable} WHERE subject = ?`,
		listRequests: (status: "open" | "met" | "all") =>
			`SELECT subject, requested_at, forgotten_at FROM ${ledgerTable}${
				status === "open"
					? " WHERE forgotten_at IS NULL"
					: status === "met"
						? " WHERE forgotten_at IS NOT NULL"
						: ""
			} ORDER BY requested_at, subject`,
		indexedEvents: `SELECT e.event_id, e.aggregate_type, e.aggregate_id, e.payload, x.paths FROM ${eventsTable} AS e JOIN ${subjectsTable} AS x ON x.event_id = e.event_id WHERE x.subject = ? ORDER BY e.global_seq`,
		snapshotRows: (snapshot: SqliteSnapshotTable) =>
			`SELECT aggregate_id, payload FROM ${snapshot.table} WHERE aggregate_id IN (${aggregatesOf}) ORDER BY aggregate_id, version`,
	};
};

const markerMetadata = (forget: ForgetOptions) => ({
	correlationId: crypto.randomUUID(),
	causationId: null,
	actor: forget.actor,
});

const markerEvent = (
	eventId: string,
	globalSeq: number,
	subject: string,
	forget: ForgetOptions,
	at: string,
): StoredEvent => ({
	globalSeq,
	eventId,
	aggregateType: forgottenStream,
	aggregateId: subject,
	version: 1,
	eventType: "SubjectForgotten",
	schemaVersion: 1,
	payload: forgottenMarker(subject, forget),
	metadata: markerMetadata(forget),
	occurredAt: new Date(at),
});

/**
 * Whether the subject's stream already holds its marker: none answers
 * false, the marker true, and anything else in that stream is refused, so
 * no event the framework did not write stands in the marker's place.
 */
const markerFound = (
	subject: string,
	row: MarkerRow | null | undefined,
): Result.Result<boolean, DataError> => {
	if (row == null) return Result.succeed(false);

	const marker = (() => {
		try {
			return isForgottenMarker(
				{
					aggregateType: forgottenStream,
					aggregateId: subject,
					version: Number(row.version),
					eventType: row.event_type,
					schemaVersion: Number(row.schema_version),
					payload: JSON.parse(row.payload) as unknown,
				},
				subject,
			);
		} catch {
			return false;
		}
	})();

	return marker
		? Result.succeed(true)
		: Result.fail(
				storageError(
					`The stream ${forgottenStream}/${subject} holds an event that is not the framework's marker: forget will not take it for one`,
					undefined,
				),
			);
};

const requestOf = (row: LedgerRow, now: number): ErasureRequest =>
	erasureRequestOf(
		{
			subject: row.subject,
			requestedAt: new Date(row.requested_at),
			forgottenAt:
				row.forgotten_at === null ? undefined : new Date(row.forgotten_at),
		},
		now,
	);

/** What `verifyForgotten` reads, the same on either face. */
const verification = (
	subject: string,
	codecs: ReadonlyMap<string, Schema.Top>,
	read: {
		readonly indexed: ReadonlyArray<{
			readonly event_id: string;
			readonly aggregate_type: string;
			readonly aggregate_id: string;
			readonly payload: string;
			readonly paths: string;
		}>;
		readonly keys: SubjectKeyEvidence;
		readonly snapshots: ReadonlyArray<{
			readonly table: string;
			readonly aggregateType: string;
			readonly aggregateId: string;
			readonly payload: string;
		}>;
		readonly request: LedgerRow | undefined;
	},
	now: number,
): ErasureVerification => {
	const remaining: Array<ErasureRemainder> = [];

	for (const row of read.indexed) {
		const reason = eventRemainder(
			JSON.parse(row.payload) as Schema.Json,
			JSON.parse(row.paths) as ReadonlyArray<string>,
			read.keys,
		);

		if (reason !== undefined) {
			remaining.push({
				kind: "event",
				eventId: row.event_id,
				aggregate: [row.aggregate_type, row.aggregate_id] as const,
				reason,
			});
		}
	}

	for (const row of read.snapshots) {
		const reason = snapshotRemainder(
			JSON.parse(row.payload) as Schema.Json,
			row.aggregateId,
			subject,
			codecs.get(row.aggregateType),
			read.keys,
		);

		if (reason !== undefined) {
			remaining.push({
				kind: "snapshot",
				table: row.table,
				aggregate: [row.aggregateType, row.aggregateId] as const,
				reason,
			});
		}
	}

	return {
		subject,
		remaining,
		request:
			read.request === undefined ? undefined : requestOf(read.request, now),
	};
};

const refuseUnprotected = (sources: ReadonlyArray<ErasureSource>) =>
	Effect.try({
		try: () => refuseUnprotectedSources(sources),
		catch: (error) =>
			storageError(
				error instanceof Error ? error.message : String(error),
				error,
			),
	});

/** The subject's keys, as the verification weighs them. */
const keyEvidence = (
	keys: SubjectKeys,
	keyStore: SubjectKeyStore,
	subject: string,
) =>
	Effect.gen(function* () {
		const status = yield* keys.status(subject);
		const versions = yield* keyStore.versions(subject);

		return {
			keyIds: new Set(versions.map((row) => row.keyId)),
			destroyed: status.state !== "active",
		} satisfies SubjectKeyEvidence;
	});

/**
 * Forgetting, the ledger and the evidence on synchronous SQLite: `forget` is
 * one immediate transaction, so nothing else writes between the key, the
 * marker and the snapshots. An append reads the key row in its own
 * transaction, so one after the `forget` fails with `SubjectForgotten`. An
 * inline projection's `forget` runs synchronously in that transaction; one
 * that suspends is stopped before the transaction rolls back, so it cannot
 * write after.
 */
export const makeSqliteErasure = <
	P extends Projection<any, any, any> = Projection<never, never>,
>(
	options: SqliteErasureOptions<P>,
): Effect.Effect<
	Erasure<SqliteInlineProjectionServices<P>>,
	DataError,
	SqliteDatabase | SubjectKeys | SubjectKeyStore
> =>
	Effect.gen(function* () {
		yield* refuseUnprotected(options.sources);

		const db = yield* SqliteDatabase;
		const keys = yield* SubjectKeys;
		const keyStore = yield* SubjectKeyStore;
		const statements = makeStatements(options);
		const inline = options.projections ?? [];
		const codecs = snapshotCodecs(options.sources);

		const attempt = <A>(message: string, run: () => A) =>
			Effect.try({
				try: run,
				catch: (error): DataError => storageError(message, error),
			});

		const run = (statement: BatchStatement): number => {
			db.run(statement.sql, ...(statement.params ?? []));

			return toSafeInteger(
				(
					db.get("SELECT changes() AS changes") as {
						readonly changes: number | bigint;
					}
				).changes,
				"changes",
			);
		};

		let covered = false;

		const requireCoverage = Effect.suspend(() =>
			covered
				? Effect.void
				: Effect.flatMap(
						attempt(
							"Failed to read the subject index",
							() =>
								db.get(statements.covered) != null &&
								db.get(statements.coverageRow) != null,
						),
						(found) => {
							if (!found) {
								return Effect.fail(
									uncoveredIndex(
										statements.subjectsTable,
										"installSqliteErasure",
									),
								);
							}

							covered = true;

							return Effect.void;
						},
					),
		);

		/** Runs the body to its end inside the open transaction, or stops it. */
		const runNow = <A>(
			effect: Effect.Effect<A, DataError, SqliteInlineProjectionServices<P>>,
			context: Context.Context<SqliteInlineProjectionServices<P>>,
		): Result.Result<A, DataError> => {
			const exit = Effect.runSyncExit(
				Effect.provide(
					Effect.provideService(effect, SqliteDatabase, db),
					context,
				),
			);

			if (Exit.isSuccess(exit)) return Result.succeed(exit.value);

			const failure = Cause.findErrorOption(exit.cause);
			const defect = Cause.squash(exit.cause);

			// A hook that suspended is still running. Stop it: what it would
			// write later lands outside the transaction about to roll back.
			if (Cause.isAsyncFiberError(defect)) defect.fiber.interruptUnsafe();

			return Result.fail(
				Option.isSome(failure)
					? failure.value
					: storageError(
							"An inline projection's forget must run synchronously and must not throw",
							defect,
						),
			);
		};

		const forgetOnce = (
			subject: string,
			forget: ForgetOptions,
			dates: LedgerDates,
		) =>
			Effect.gen(function* () {
				yield* requireCoverage;

				const context =
					yield* Effect.context<SqliteInlineProjectionServices<P>>();

				const at = new Date(yield* Clock.currentTimeMillis).toISOString();

				const body = Effect.gen(function* () {
					for (const statement of statements.destroyKey(subject, at)) {
						run(statement);
					}

					const there = yield* Effect.fromResult(
						markerFound(
							subject,
							db.get(statements.markerRow, forgottenStream, subject) as
								| MarkerRow
								| undefined,
						),
					);

					const appended = !there;

					if (appended) {
						const eventId = crypto.randomUUID();

						run(statements.marker(eventId, subject, forget, at));

						const globalSeq = toSafeInteger(
							(
								db.get("SELECT last_insert_rowid() AS seq") as {
									readonly seq: number | bigint;
								}
							).seq,
							"global_seq",
						);

						const stored = markerEvent(eventId, globalSeq, subject, forget, at);

						for (const projection of inline) {
							yield* inlineForgetFailed(
								projection.name,
								subject,
							)(applyProjection(projection, stored));
						}
					}

					let snapshotsDeleted = 0;

					for (const statement of statements.deleteSnapshots(subject)) {
						snapshotsDeleted += run(statement);
					}

					run(statements.closeRequest(subject, at, dates));

					const row = db.get(statements.readRequest, subject) as LedgerRow;

					return { appended, snapshotsDeleted, row };
				});

				const result = yield* Effect.fromResult(
					runSqliteImmediateTransaction(db, () =>
						runNow(
							Effect.catchDefect(body, (defect) =>
								Effect.fail(
									storageError(`Failed to forget ${subject}`, defect),
								),
							),
							context,
						),
					),
				);

				// The key went with the transaction: every cache lets it go,
				// and nothing is written again.
				yield* keys.evict(subject);

				const request = requestOf(result.row, Date.parse(at));

				return {
					forgotten: {
						subject,
						forgottenAt: request.forgottenAt ?? at,
						appended: result.appended,
						snapshotsDeleted: result.snapshotsDeleted,
					} satisfies Forgotten,
					request,
				};
			});

		return makeErasure({
			forgetOnce,
			onForgotten: options.onForgotten,
			requestErasure: (subject, receivedAt) =>
				attempt(`Failed to record the request of ${subject}`, () => {
					run(statements.openRequest(subject, receivedAt));

					return db.get(statements.readRequest, subject) as LedgerRow;
				}),
			listRequests: (status) =>
				attempt(
					"Failed to read the erasure requests",
					() =>
						db.all(statements.listRequests(status)) as ReadonlyArray<LedgerRow>,
				),
			verifyForgotten: (subject) =>
				Effect.gen(function* () {
					yield* requireCoverage;

					const now = yield* Clock.currentTimeMillis;
					const evidence = yield* keyEvidence(keys, keyStore, subject);

					return yield* attempt(`Failed to verify ${subject}`, () =>
						verification(
							subject,
							codecs,
							{
								indexed: db.all(statements.indexedEvents, subject) as never,
								keys: evidence,
								snapshots: statements.snapshots.flatMap((snapshot) =>
									(
										db.all(
											statements.snapshotRows(snapshot),
											subject,
											snapshot.aggregateType,
										) as ReadonlyArray<{
											readonly aggregate_id: string;
											readonly payload: string;
										}>
									).map((row) => ({
										table: snapshot.table,
										aggregateType: snapshot.aggregateType,
										aggregateId: row.aggregate_id,
										payload: row.payload,
									})),
								),
								request:
									(db.get(statements.readRequest, subject) as
										| LedgerRow
										| null
										| undefined) ?? undefined,
							},
							now,
						),
					);
				}),
		});
	});

/**
 * Forgetting, the ledger and the evidence on a SQLite reached asynchronously
 * — D1, Durable Objects, libSQL. `forget` is one batch, which holds no read:
 * whether the marker is there is read before it, and a plain insert of the
 * marker refuses the whole batch when another `forget` got there first, which
 * then runs again with nothing to append. An append's batch checks the key
 * row in the same way, so one after the `forget` fails with
 * `SubjectForgotten`. Inline projections write through the database as a
 * batch projector's do: their statements join the batch.
 */
export const makeSqliteAsyncErasure = <
	P extends Projection<any, any, any> = Projection<never, never>,
>(
	options: SqliteErasureOptions<P>,
): Effect.Effect<
	Erasure<SqliteInlineProjectionServices<P>>,
	DataError,
	SqliteAsyncDatabase | SubjectKeys | SubjectKeyStore
> =>
	Effect.gen(function* () {
		yield* refuseUnprotected(options.sources);

		const db = yield* SqliteAsyncDatabase;
		const keys = yield* SubjectKeys;
		const keyStore = yield* SubjectKeyStore;
		const statements = makeStatements(options);
		const inline = options.projections ?? [];
		const codecs = snapshotCodecs(options.sources);

		const attempt = <A>(message: string, run: () => Promise<A>) =>
			Effect.tryPromise({
				try: run,
				catch: (error): DataError => storageError(message, error),
			});

		let covered = false;

		const requireCoverage = Effect.suspend(() =>
			covered
				? Effect.void
				: Effect.flatMap(
						attempt(
							"Failed to read the subject index",
							async () =>
								(await db.get(statements.covered)) != null &&
								(await db.get(statements.coverageRow)) != null,
						),
						(found) => {
							if (!found) {
								return Effect.fail(
									uncoveredIndex(
										statements.subjectsTable,
										"installSqliteAsyncErasure",
									),
								);
							}

							covered = true;

							return Effect.void;
						},
					),
		);

		const readRequest = (subject: string) =>
			attempt(`Failed to read the request of ${subject}`, () =>
				db.get<LedgerRow>(statements.readRequest, subject),
			);

		const markerThere = (subject: string) =>
			Effect.flatMap(
				attempt(`Failed to read the marker of ${subject}`, () =>
					db.get<MarkerRow>(statements.markerRow, forgottenStream, subject),
				),
				(row) => Effect.fromResult(markerFound(subject, row)),
			);

		const batchOnce = (
			subject: string,
			forget: ForgetOptions,
			dates: LedgerDates,
		) =>
			Effect.gen(function* () {
				const at = new Date(yield* Clock.currentTimeMillis).toISOString();
				const append = !(yield* markerThere(subject));
				const batch: Array<BatchStatement> = [
					...statements.destroyKey(subject, at),
				];

				if (append) {
					const eventId = crypto.randomUUID();

					batch.push(statements.marker(eventId, subject, forget, at));

					const stored = markerEvent(eventId, 0, subject, forget, at);

					for (const projection of inline) {
						yield* Effect.provideService(
							inlineForgetFailed(
								projection.name,
								subject,
							)(applyProjection(projection, stored)),
							SqliteDatabase,
							recorder(batch),
						);
					}
				}

				const snapshotsFrom = batch.length;

				batch.push(...statements.deleteSnapshots(subject));
				batch.push(statements.closeRequest(subject, at, dates));

				const results = yield* Effect.tryPromise({
					try: () => db.batch(batch),
					catch: (error): DataError => {
						const constraint = uniqueConstraintOf(error);

						return constraint === undefined
							? storageError(`Failed to forget ${subject}`, error)
							: constraintViolation(constraint, error);
					},
				});

				const snapshotsDeleted = results
					.slice(snapshotsFrom, snapshotsFrom + statements.snapshots.length)
					.reduce((sum, result) => sum + Number(result.affectedRows), 0);

				return { appended: append, snapshotsDeleted, at };
			});

		const forgetOnce = (
			subject: string,
			forget: ForgetOptions,
			dates: LedgerDates,
		) =>
			Effect.gen(function* () {
				yield* requireCoverage;

				// A plain insert of the marker refuses a second one, and the
				// batch with it: run again, it finds the marker there.
				const result = yield* batchOnce(subject, forget, dates).pipe(
					Effect.catchTag("ConstraintViolation", (violation) =>
						Effect.flatMap(markerThere(subject), (there) =>
							there
								? batchOnce(subject, forget, dates)
								: Effect.fail(violation),
						),
					),
				);

				// The batch destroyed the key: every cache lets it go, and
				// nothing is written again.
				yield* keys.evict(subject);

				const row = yield* readRequest(subject);

				if (row === undefined) {
					return yield* Effect.fail(
						storageError(`The request of ${subject} was not closed`, undefined),
					);
				}

				const request = requestOf(row, Date.parse(result.at));

				return {
					forgotten: {
						subject,
						forgottenAt: request.forgottenAt ?? result.at,
						appended: result.appended,
						snapshotsDeleted: result.snapshotsDeleted,
					} satisfies Forgotten,
					request,
				};
			});

		return makeErasure({
			forgetOnce,
			onForgotten: options.onForgotten,
			requestErasure: (subject, receivedAt) =>
				Effect.flatMap(
					attempt(`Failed to record the request of ${subject}`, () =>
						db.batch([statements.openRequest(subject, receivedAt)]),
					),
					() =>
						Effect.flatMap(readRequest(subject), (row) =>
							row === undefined
								? Effect.fail(
										storageError(
											`The request of ${subject} was not recorded`,
											undefined,
										),
									)
								: Effect.succeed(row),
						),
				),
			listRequests: (status) =>
				attempt("Failed to read the erasure requests", () =>
					db.all<LedgerRow>(statements.listRequests(status)),
				),
			verifyForgotten: (subject) =>
				Effect.gen(function* () {
					yield* requireCoverage;

					const now = yield* Clock.currentTimeMillis;
					const evidence = yield* keyEvidence(keys, keyStore, subject);

					const indexed = yield* attempt(`Failed to verify ${subject}`, () =>
						db.all<{
							readonly event_id: string;
							readonly aggregate_type: string;
							readonly aggregate_id: string;
							readonly payload: string;
							readonly paths: string;
						}>(statements.indexedEvents, subject),
					);

					const snapshots = yield* Effect.forEach(
						statements.snapshots,
						(snapshot) =>
							Effect.map(
								attempt(`Failed to verify ${subject}`, () =>
									db.all<{
										readonly aggregate_id: string;
										readonly payload: string;
									}>(
										statements.snapshotRows(snapshot),
										subject,
										snapshot.aggregateType,
									),
								),
								(rows) =>
									rows.map((row) => ({
										table: snapshot.table,
										aggregateType: snapshot.aggregateType,
										aggregateId: row.aggregate_id,
										payload: row.payload,
									})),
							),
					);

					return verification(
						subject,
						codecs,
						{
							indexed,
							keys: evidence,
							snapshots: snapshots.flat(),
							request: yield* readRequest(subject),
						},
						now,
					);
				}),
		});
	});

/** Stands in for the database while inline projections run: keeps what they write. */
const recorder = (statements: Array<BatchStatement>): SqliteDatabase => ({
	run: (sql, ...params) => {
		statements.push({ sql, params });
	},
	exec: (sql) => {
		statements.push({ sql });
	},
	all: () => {
		throw new Error(
			"An inline projection's forget on an asynchronous SQLite can only write: its statements join the forgetting batch",
		);
	},
	get: () => {
		throw new Error(
			"An inline projection's forget on an asynchronous SQLite can only write: its statements join the forgetting batch",
		);
	},
	transaction: (fn) => fn,
});

/** The service around one store's `forgetOnce` and ledger reads. */
const makeErasure = <R>(parts: {
	readonly forgetOnce: (
		subject: string,
		forget: ForgetOptions,
		dates: LedgerDates,
	) => Effect.Effect<
		{ readonly forgotten: Forgotten; readonly request: ErasureRequest },
		DataError,
		R
	>;
	readonly onForgotten:
		| ((request: ErasureRequest) => Effect.Effect<void>)
		| undefined;
	readonly requestErasure: (
		subject: string,
		receivedAt: string,
	) => Effect.Effect<LedgerRow, DataError>;
	readonly listRequests: (
		status: "open" | "met" | "all",
	) => Effect.Effect<ReadonlyArray<LedgerRow>, DataError>;
	readonly verifyForgotten: (
		subject: string,
	) => Effect.Effect<ErasureVerification, DataError>;
}): Erasure<R> => {
	const forgetWith = (
		subject: string,
		forgetOptions: ForgetOptions,
		dates: LedgerDates,
	) =>
		Effect.gen(function* () {
			const { forgotten, request } = yield* parts.forgetOnce(
				subject,
				forgetOptions,
				dates,
			);

			if (parts.onForgotten !== undefined) yield* parts.onForgotten(request);

			return forgotten;
		});

	return {
		forget: (subject, forgetOptions) => forgetWith(subject, forgetOptions, {}),
		requestErasure: (subject, requestOptions) =>
			Effect.gen(function* () {
				const now = yield* Clock.currentTimeMillis;
				const receivedAt = (
					requestOptions?.receivedAt ?? new Date(now)
				).toISOString();

				return requestOf(yield* parts.requestErasure(subject, receivedAt), now);
			}),
		erasureRequests: (listOptions) =>
			Effect.gen(function* () {
				const now = yield* Clock.currentTimeMillis;
				const rows = yield* parts.listRequests(listOptions?.status ?? "all");

				return rows.map((row) => requestOf(row, now));
			}),
		verifyForgotten: parts.verifyForgotten,
		reapplyErasures: (entries, reapplyOptions) =>
			Effect.gen(function* () {
				let appended = 0;

				for (const entry of entries as Iterable<ErasureLedgerEntry>) {
					const forgotten = yield* forgetWith(
						entry.subject,
						reapplyOptions ?? reapplyReason,
						{
							requestedAt: entry.requestedAt,
							forgottenAt: entry.forgottenAt,
						},
					);

					if (forgotten.appended) appended += 1;
				}

				return appended;
			}),
	};
};
