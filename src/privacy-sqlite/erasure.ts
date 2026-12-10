import {
	type BatchStatement,
	type DataError,
	type Projection,
	type StoredEvent,
	applyProjection,
	constraintViolation,
	forgottenStream,
	storageError,
	toSafeInteger,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	eventSubjectsTableName,
	makeEventSubjectsTableSql,
	runSqliteImmediateTransaction,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import {
	DEFAULT_LEDGER_TABLE,
	type Erasure,
	type ErasureOptions,
	type ErasureRequest,
	type ErasureVerification,
	type ForgetOptions,
	type Forgotten,
	SubjectKeyStore,
	SubjectKeys,
	erasureRequestOf,
	forgottenMarker,
	inlineForgetFailed,
	protectedTypes,
	reapplyReason,
	remainingEvents,
	remainingSnapshots,
} from "@lemol/framework/privacy";
import { Clock, Effect } from "effect";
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

interface InstallOptions {
	readonly eventsTable?: string | undefined;
	readonly ledgerTable?: string | undefined;
}

/**
 * Creates the ledger, and the subject index `forget` finds snapshots by, if
 * they are missing. Safe to run on every start.
 */
export const installSqliteErasure = (
	options: InstallOptions = {},
): Effect.Effect<void, DataError, SqliteDatabase> =>
	Effect.flatMap(SqliteDatabase, (db) =>
		Effect.try({
			try: () => {
				db.exec(makeEventSubjectsTableSql(options.eventsTable));

				for (const statement of makeSqliteErasureLedgerSql(
					options.ledgerTable,
				)) {
					db.exec(statement);
				}
			},
			catch: (error) => storageError("Failed to install the erasure", error),
		}),
	);

/** `installSqliteErasure`, for a store reached asynchronously. */
export const installSqliteAsyncErasure = (
	options: InstallOptions = {},
): Effect.Effect<void, DataError, SqliteAsyncDatabase> =>
	Effect.flatMap(SqliteAsyncDatabase, (db) =>
		Effect.tryPromise({
			try: async () => {
				await db.exec(makeEventSubjectsTableSql(options.eventsTable));

				for (const statement of makeSqliteErasureLedgerSql(
					options.ledgerTable,
				)) {
					await db.exec(statement);
				}
			},
			catch: (error) => storageError("Failed to install the erasure", error),
		}),
	);

interface LedgerRow {
	readonly subject: string;
	readonly requested_at: string;
	readonly forgotten_at: string | null;
}

/** What the inline projections need, beside the database this service has. */
export type SqliteInlineProjectionServices<P> =
	P extends Projection<any, infer R, any> ? Exclude<R, SqliteDatabase> : never;

/**
 * Every statement of one `forget`, the same on either face: the key, the
 * marker, the snapshots and the ledger. The marker goes in with a plain
 * insert, so the stream's version guard refuses a second one, and the rest
 * of its transaction or batch with it.
 */
const makeStatements = <P>(options: SqliteErasureOptions<P>) => {
	const eventsTable = options.eventsTable ?? "events";
	const subjectsTable = eventSubjectsTableName(eventsTable);
	const keysTable = tableOf(options.keysTable);
	const ledgerTable = tableOf(options.ledgerTable ?? DEFAULT_LEDGER_TABLE);
	const snapshots = options.snapshots ?? [];

	const aggregatesOf = `SELECT e.aggregate_id FROM ${eventsTable} AS e JOIN ${subjectsTable} AS x ON x.event_id = e.event_id WHERE x.subject = ? AND e.aggregate_type = ?`;

	return {
		eventsTable,
		subjectsTable,
		ledgerTable,
		snapshots,
		markerExists: `SELECT 1 AS found FROM ${eventsTable} WHERE aggregate_type = ? AND aggregate_id = ? LIMIT 1`,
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
		closeRequest: (subject: string, at: string): BatchStatement => ({
			sql: `INSERT INTO ${ledgerTable} (subject, requested_at, forgotten_at) VALUES (?, ?, ?) ON CONFLICT(subject) DO UPDATE SET forgotten_at = COALESCE(forgotten_at, excluded.forgotten_at)`,
			params: [subject, at, at],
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
		indexedEvents: `SELECT e.event_id, e.aggregate_type, e.aggregate_id FROM ${eventsTable} AS e JOIN ${subjectsTable} AS x ON x.event_id = e.event_id WHERE x.subject = ? ORDER BY e.global_seq`,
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

const missingIndex = (subjectsTable: string): DataError =>
	storageError(
		`The subject index ${subjectsTable} is missing: create it with installSqliteErasure()`,
		undefined,
	);

/** What `verifyForgotten` reads, the same on either face. */
const verification = (
	subject: string,
	protectedAggregates: ReadonlySet<string>,
	read: {
		readonly indexed: ReadonlyArray<{
			readonly event_id: string;
			readonly aggregate_type: string;
			readonly aggregate_id: string;
		}>;
		readonly keyDestroyed: boolean;
		readonly keyIds: ReadonlyArray<string>;
		readonly snapshots: ReadonlyArray<{
			readonly table: string;
			readonly aggregateType: string;
			readonly aggregateId: string;
			readonly payload: string;
		}>;
		readonly request: LedgerRow | undefined;
	},
	now: number,
): ErasureVerification => ({
	subject,
	remaining: [
		...remainingEvents(
			read.indexed.map((row) => ({
				eventId: row.event_id,
				aggregateType: row.aggregate_type,
				aggregateId: row.aggregate_id,
			})),
			protectedAggregates,
			read.keyDestroyed,
		),
		...remainingSnapshots(read.snapshots, protectedAggregates, read.keyIds),
	],
	request:
		read.request === undefined ? undefined : requestOf(read.request, now),
});

/**
 * Forgetting, the ledger and the evidence on synchronous SQLite: `forget` is
 * one immediate transaction, so nothing else writes between the key, the
 * marker and the snapshots. An append reads the key row in its own
 * transaction, so one after the `forget` fails with `SubjectForgotten`.
 */
export const makeSqliteErasure = <
	P extends Projection<any, any, any> = Projection<never, never>,
>(
	options: SqliteErasureOptions<P>,
): Effect.Effect<
	Erasure<SqliteInlineProjectionServices<P>>,
	never,
	SqliteDatabase | SubjectKeys | SubjectKeyStore
> =>
	Effect.gen(function* () {
		const db = yield* SqliteDatabase;
		const keys = yield* SubjectKeys;
		const keyStore = yield* SubjectKeyStore;
		const statements = makeStatements(options);
		const inline = options.projections ?? [];
		const protectedAggregates = protectedTypes(options.sources);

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

		const requireIndex = Effect.flatMap(
			attempt("Failed to read the subject index", () =>
				db.get(
					"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
					statements.subjectsTable,
				),
			),
			(found) =>
				found == null
					? Effect.fail(missingIndex(statements.subjectsTable))
					: Effect.void,
		);

		const forgetOnce = (subject: string, forget: ForgetOptions) =>
			Effect.gen(function* () {
				yield* requireIndex;

				const fiber =
					yield* Effect.context<SqliteInlineProjectionServices<P>>();

				const at = new Date(yield* Clock.currentTimeMillis).toISOString();

				const body = Effect.gen(function* () {
					for (const statement of statements.destroyKey(subject, at)) {
						run(statement);
					}

					const existing = db.get(
						statements.markerExists,
						forgottenStream,
						subject,
					);

					const appended = existing == null;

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

					run(statements.closeRequest(subject, at));

					const row = db.get(statements.readRequest, subject) as LedgerRow;

					return { appended, snapshotsDeleted, row };
				});

				const result = yield* Effect.fromResult(
					runSqliteImmediateTransaction(db, () =>
						Effect.runSyncWith(fiber)(
							Effect.result(Effect.provideService(body, SqliteDatabase, db)),
						),
					),
				);

				// Outside the transaction, where its own may run: every cache
				// that holds the key lets it go.
				yield* keys.destroy(subject);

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
					yield* requireIndex;

					const now = yield* Clock.currentTimeMillis;
					const status = yield* keys.status(subject);
					const keyIds = (yield* keyStore.versions(subject)).map(
						(row) => row.keyId,
					);

					return yield* attempt(`Failed to verify ${subject}`, () =>
						verification(
							subject,
							protectedAggregates,
							{
								indexed: db.all(statements.indexedEvents, subject) as never,
								keyDestroyed: status.state !== "active",
								keyIds,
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
	never,
	SqliteAsyncDatabase | SubjectKeys | SubjectKeyStore
> =>
	Effect.gen(function* () {
		const db = yield* SqliteAsyncDatabase;
		const keys = yield* SubjectKeys;
		const keyStore = yield* SubjectKeyStore;
		const statements = makeStatements(options);
		const inline = options.projections ?? [];
		const protectedAggregates = protectedTypes(options.sources);

		const attempt = <A>(message: string, run: () => Promise<A>) =>
			Effect.tryPromise({
				try: run,
				catch: (error): DataError => storageError(message, error),
			});

		let indexSeen = false;

		const requireIndex = Effect.suspend(() =>
			indexSeen
				? Effect.void
				: Effect.flatMap(
						attempt("Failed to read the subject index", () =>
							db.get(
								"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
								statements.subjectsTable,
							),
						),
						(found) => {
							if (found == null) {
								return Effect.fail(missingIndex(statements.subjectsTable));
							}

							indexSeen = true;

							return Effect.void;
						},
					),
		);

		const readRequest = (subject: string) =>
			attempt(`Failed to read the request of ${subject}`, () =>
				db.get<LedgerRow>(statements.readRequest, subject),
			);

		const markerThere = (subject: string) =>
			Effect.map(
				attempt(`Failed to read the marker of ${subject}`, () =>
					db.get(statements.markerExists, forgottenStream, subject),
				),
				(row) => row != null,
			);

		const batchOnce = (subject: string, forget: ForgetOptions) =>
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
				batch.push(statements.closeRequest(subject, at));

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

		const forgetOnce = (subject: string, forget: ForgetOptions) =>
			Effect.gen(function* () {
				yield* requireIndex;

				// A plain insert of the marker refuses a second one, and the
				// batch with it: run again, it finds the marker there.
				const result = yield* batchOnce(subject, forget).pipe(
					Effect.catchTag("ConstraintViolation", (violation) =>
						Effect.flatMap(markerThere(subject), (there) =>
							there ? batchOnce(subject, forget) : Effect.fail(violation),
						),
					),
				);

				yield* keys.destroy(subject);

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
					yield* requireIndex;

					const now = yield* Clock.currentTimeMillis;
					const status = yield* keys.status(subject);
					const keyIds = (yield* keyStore.versions(subject)).map(
						(row) => row.keyId,
					);

					const indexed = yield* attempt(`Failed to verify ${subject}`, () =>
						db.all<{
							readonly event_id: string;
							readonly aggregate_type: string;
							readonly aggregate_id: string;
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
						protectedAggregates,
						{
							indexed,
							keyDestroyed: status.state !== "active",
							keyIds,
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
	const forget: Erasure<R>["forget"] = (subject, forgetOptions) =>
		Effect.gen(function* () {
			const { forgotten, request } = yield* parts.forgetOnce(
				subject,
				forgetOptions,
			);

			if (parts.onForgotten !== undefined) yield* parts.onForgotten(request);

			return forgotten;
		});

	return {
		forget,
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

				for (const entry of entries) {
					const forgotten = yield* forget(
						entry.subject,
						reapplyOptions ?? reapplyReason,
					);

					if (forgotten.appended) appended += 1;
				}

				return appended;
			}),
	};
};
