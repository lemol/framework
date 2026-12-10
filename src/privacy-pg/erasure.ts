import {
	type DataError,
	type Projection,
	applyProjection,
	forgottenSource,
	forgottenStream,
	storageError,
} from "@lemol/framework/core";
import {
	DEFAULT_EVENTS_TABLE,
	DEFAULT_SNAPSHOTS_TABLE,
	asDataError,
	installSchema,
	makePgEventSubjectsTableSql,
	makePgRepository,
	quoteIdentifier,
	subjectsTableName,
	transactional,
} from "@lemol/framework/eventstore-pg";
import {
	DEFAULT_LEDGER_TABLE,
	type Erasure,
	type ErasureOptions,
	type ErasureRequest,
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
import { SqlClient } from "effect/sql/SqlClient";
import { DEFAULT_SUBJECT_KEYS_TABLE } from "./schema";

/**
 * Forgetting a subject on Postgres, in one transaction of the `SqlClient` in
 * context, with the subject's keys beside the events.
 *
 * @module privacy-pg/erasure
 */

export interface PgErasureOptions<P> extends ErasureOptions<P> {
	/** The events table; `events` by default. */
	readonly eventsTable?: string | undefined;
	/** The wrapped-key table; `subject_keys` by default. */
	readonly keysTable?: string | undefined;
	/** Snapshot tables to clear; `["snapshots"]` by default. */
	readonly snapshotsTables?: ReadonlyArray<string> | undefined;
}

/** The ledger of erasure requests: a subject's id and its dates. */
export const makePgErasureLedgerSql = (
	table: string = DEFAULT_LEDGER_TABLE,
): ReadonlyArray<string> => {
	const bare = table.split(".").at(-1) ?? table;

	return [
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(table)} (
			subject text PRIMARY KEY,
			requested_at timestamptz NOT NULL,
			forgotten_at timestamptz
		)`,
		`CREATE INDEX IF NOT EXISTS ${quoteIdentifier(`${bare}_open`)}
			ON ${quoteIdentifier(table)} (requested_at)
			WHERE forgotten_at IS NULL`,
	];
};

/**
 * Creates the ledger, and the subject index `forget` finds snapshots by, if
 * they are missing. Safe to run on every start.
 */
export const installPgErasure = (
	options: {
		readonly eventsTable?: string | undefined;
		readonly ledgerTable?: string | undefined;
	} = {},
): Effect.Effect<void, DataError, SqlClient> =>
	installSchema([
		...makePgEventSubjectsTableSql(options.eventsTable),
		...makePgErasureLedgerSql(options.ledgerTable),
	]);

interface LedgerRow {
	readonly subject: string;
	readonly requested_at: Date | string;
	readonly forgotten_at: Date | string | null;
}

/** What the inline projections need, beside the client this service has. */
export type InlineProjectionServices<P> =
	P extends Projection<any, infer R, any> ? Exclude<R, SqlClient> : never;

/**
 * Forgetting, the ledger and the evidence on Postgres.
 *
 * `forget` takes the subject's key row before it writes anything: an append
 * of a protected source reads that row `FOR SHARE` in its own transaction,
 * so it either commits before the marker or waits and reads the key
 * destroyed, failing with `SubjectForgotten` whatever key its node holds in
 * memory. With the keys on a client of their own, the key goes in a
 * transaction of its own, and that meeting is lost.
 */
export const makePgErasure = <
	P extends Projection<any, any, any> = Projection<never, never>,
>(
	options: PgErasureOptions<P>,
): Effect.Effect<
	Erasure<InlineProjectionServices<P>>,
	never,
	SqlClient | SubjectKeys | SubjectKeyStore
> =>
	Effect.gen(function* () {
		const client = yield* SqlClient;
		const sql = client.withoutTransforms();
		const keys = yield* SubjectKeys;
		const keyStore = yield* SubjectKeyStore;

		const eventsTableName = options.eventsTable ?? DEFAULT_EVENTS_TABLE;
		const subjectsTable = subjectsTableName(eventsTableName);
		const keysTableName = options.keysTable ?? DEFAULT_SUBJECT_KEYS_TABLE;

		const events = sql(eventsTableName);
		const index = sql(subjectsTable);
		const keysTable = sql(keysTableName);
		const ledger = sql(options.ledgerTable ?? DEFAULT_LEDGER_TABLE);

		const snapshotsTables =
			options.snapshotsTables ?? ([DEFAULT_SNAPSHOTS_TABLE] as const);

		const inline = options.projections ?? [];
		const protectedAggregates = protectedTypes(options.sources);

		const literal = (name: string) =>
			sql.literal(`'${quoteIdentifier(name).replaceAll("'", "''")}'`);

		const markers = yield* makePgRepository({
			...forgottenSource,
			tableName: eventsTableName,
			evolve: (state: undefined) => state,
			initial: () => undefined,
		});

		// A positive probe is cached; an absence is probed again.
		const present = new Set<string>();

		const probe = (name: string): Effect.Effect<boolean, DataError> => {
			if (present.has(name)) return Effect.succeed(true);

			return sql<{ readonly present: boolean }>`
				SELECT to_regclass(${literal(name)}) IS NOT NULL AS present
			`.pipe(
				asDataError(`Failed to look for ${name}`),
				Effect.map((rows) => {
					if (rows[0]?.present !== true) return false;

					present.add(name);

					return true;
				}),
			);
		};

		const requireIndex = Effect.flatMap(probe(subjectsTable), (found) =>
			found
				? Effect.void
				: Effect.fail(
						storageError(
							`The subject index ${subjectsTable} is missing: create it with installPgErasure()`,
							undefined,
						),
					),
		);

		const toRequest = (row: LedgerRow, now: number): ErasureRequest =>
			erasureRequestOf(
				{
					subject: row.subject,
					requestedAt: new Date(row.requested_at),
					forgottenAt:
						row.forgotten_at === null ? undefined : new Date(row.forgotten_at),
				},
				now,
			);

		// The subject's aggregates, by the index, for the snapshots to go.
		const aggregatesOf = (subject: string) => sql`
			SELECT DISTINCT e.aggregate_type, e.aggregate_id
			FROM ${events} AS e
			JOIN ${index} AS x ON x.event_id = e.event_id
			WHERE x.subject = ${subject}
		`;

		const forgetOnce = (subject: string, forgetOptions: ForgetOptions) =>
			transactional(
				sql,
				`Failed to forget ${subject}`,
			)(
				Effect.gen(function* () {
					yield* requireIndex;

					// The key row first, before anything is written: an append
					// holding it commits before the marker, and one after reads
					// it destroyed.
					if (yield* probe(keysTableName)) {
						yield* sql`
							SELECT version FROM ${keysTable}
							WHERE subject = ${subject} AND version = 1
							FOR UPDATE
						`.pipe(asDataError(`Failed to lock the key of ${subject}`));
					}

					yield* keys.destroy(subject);

					const existing = yield* sql`
						SELECT 1 AS found FROM ${events}
						WHERE aggregate_type = ${forgottenStream} AND aggregate_id = ${subject}
						LIMIT 1
					`.pipe(asDataError(`Failed to read the marker of ${subject}`));

					const appended = existing.length === 0;

					if (appended) {
						const stored = yield* markers.append(
							subject,
							0,
							[forgottenMarker(subject, forgetOptions)],
							{
								correlationId: crypto.randomUUID(),
								causationId: null,
								actor: forgetOptions.actor,
							},
						);

						// The bus never sees the marker: its inline projections
						// reach it here, in the same transaction.
						for (const projection of inline) {
							for (const event of stored) {
								yield* inlineForgetFailed(
									projection.name,
									subject,
								)(applyProjection(projection, event));
							}
						}
					}

					let snapshotsDeleted = 0;

					for (const table of snapshotsTables) {
						const deleted = yield* sql`
							DELETE FROM ${sql(table)} AS s
							USING (${aggregatesOf(subject)}) AS a
							WHERE s.aggregate_type = a.aggregate_type
								AND s.aggregate_id = a.aggregate_id
							RETURNING s.aggregate_id
						`.pipe(asDataError(`Failed to delete the snapshots of ${subject}`));

						snapshotsDeleted += deleted.length;
					}

					const now = new Date(yield* Clock.currentTimeMillis).toISOString();

					// A second forget keeps the first date.
					const rows = yield* sql<LedgerRow>`
						INSERT INTO ${ledger} AS l (subject, requested_at, forgotten_at)
						VALUES (${subject}, ${now}::timestamptz, ${now}::timestamptz)
						ON CONFLICT (subject) DO UPDATE
						SET forgotten_at = coalesce(l.forgotten_at, excluded.forgotten_at)
						RETURNING subject, requested_at, forgotten_at
					`.pipe(asDataError(`Failed to close the request of ${subject}`));

					const request = toRequest(rows[0]!, Date.parse(now));

					return {
						forgotten: {
							subject,
							forgottenAt: request.forgottenAt ?? now,
							appended,
							snapshotsDeleted,
						},
						request,
					};
				}),
			);

		const forget: Erasure<InlineProjectionServices<P>>["forget"] = (
			subject,
			forgetOptions,
		) =>
			Effect.gen(function* () {
				const { forgotten, request } = yield* forgetOnce(
					subject,
					forgetOptions,
				);

				if (options.onForgotten !== undefined) {
					yield* options.onForgotten(request);
				}

				return forgotten;
			}) as Effect.Effect<Forgotten, DataError, InlineProjectionServices<P>>;

		const requestErasure: Erasure["requestErasure"] = (
			subject,
			requestOptions,
		) =>
			Effect.gen(function* () {
				const now = yield* Clock.currentTimeMillis;
				const receivedAt = (
					requestOptions?.receivedAt ?? new Date(now)
				).toISOString();

				const rows = yield* sql<LedgerRow>`
					INSERT INTO ${ledger} AS l (subject, requested_at)
					VALUES (${subject}, ${receivedAt}::timestamptz)
					ON CONFLICT (subject) DO UPDATE SET subject = l.subject
					RETURNING subject, requested_at, forgotten_at
				`.pipe(asDataError(`Failed to record the request of ${subject}`));

				return toRequest(rows[0]!, now);
			});

		const erasureRequests: Erasure["erasureRequests"] = (listOptions) =>
			Effect.gen(function* () {
				const now = yield* Clock.currentTimeMillis;
				const status = listOptions?.status ?? "all";

				const rows = yield* (
					status === "open"
						? sql<LedgerRow>`
							SELECT subject, requested_at, forgotten_at FROM ${ledger}
							WHERE forgotten_at IS NULL
							ORDER BY requested_at, subject
						`
						: status === "met"
							? sql<LedgerRow>`
								SELECT subject, requested_at, forgotten_at FROM ${ledger}
								WHERE forgotten_at IS NOT NULL
								ORDER BY requested_at, subject
							`
							: sql<LedgerRow>`
								SELECT subject, requested_at, forgotten_at FROM ${ledger}
								ORDER BY requested_at, subject
							`
				).pipe(asDataError("Failed to read the erasure requests"));

				return rows.map((row) => toRequest(row, now));
			});

		const verifyForgotten: Erasure["verifyForgotten"] = (subject) =>
			Effect.gen(function* () {
				yield* requireIndex;

				const now = yield* Clock.currentTimeMillis;

				const indexed = yield* sql<{
					readonly event_id: string;
					readonly aggregate_type: string;
					readonly aggregate_id: string;
				}>`
					SELECT e.event_id::text AS event_id, e.aggregate_type, e.aggregate_id
					FROM ${events} AS e
					JOIN ${index} AS x ON x.event_id = e.event_id
					WHERE x.subject = ${subject}
					ORDER BY e.transaction_id, e.global_seq
				`.pipe(asDataError(`Failed to read the events of ${subject}`));

				const status = yield* keys.status(subject);
				const keyIds = (yield* keyStore.versions(subject)).map(
					(row) => row.keyId,
				);

				const snapshots: Array<{
					readonly table: string;
					readonly aggregateType: string;
					readonly aggregateId: string;
					readonly payload: string;
				}> = [];

				for (const table of snapshotsTables) {
					const rows = yield* sql<{
						readonly aggregate_type: string;
						readonly aggregate_id: string;
						readonly payload: string;
					}>`
						SELECT s.aggregate_type, s.aggregate_id, s.payload::text AS payload
						FROM ${sql(table)} AS s
						JOIN (${aggregatesOf(subject)}) AS a
							ON s.aggregate_type = a.aggregate_type
							AND s.aggregate_id = a.aggregate_id
						ORDER BY s.aggregate_type, s.aggregate_id
					`.pipe(asDataError(`Failed to read the snapshots of ${subject}`));

					for (const row of rows) {
						snapshots.push({
							table,
							aggregateType: row.aggregate_type,
							aggregateId: row.aggregate_id,
							payload: row.payload,
						});
					}
				}

				const entry = yield* sql<LedgerRow>`
					SELECT subject, requested_at, forgotten_at FROM ${ledger}
					WHERE subject = ${subject}
				`.pipe(asDataError(`Failed to read the request of ${subject}`));

				return {
					subject,
					remaining: [
						...remainingEvents(
							indexed.map((row) => ({
								eventId: row.event_id,
								aggregateType: row.aggregate_type,
								aggregateId: row.aggregate_id,
							})),
							protectedAggregates,
							status.state !== "active",
						),
						...remainingSnapshots(snapshots, protectedAggregates, keyIds),
					],
					request:
						entry[0] === undefined ? undefined : toRequest(entry[0], now),
				};
			});

		const reapplyErasures: Erasure<
			InlineProjectionServices<P>
		>["reapplyErasures"] = (entries, reapplyOptions) =>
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
			});

		return {
			forget,
			requestErasure,
			erasureRequests,
			verifyForgotten,
			reapplyErasures,
		};
	});
