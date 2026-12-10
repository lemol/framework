import {
	type DataError,
	type RewriteEventsOptions,
	type RewriteResult,
	type RewriteSelect,
	type RewrittenType,
	type StoredEvent,
	answerOf,
	rewriteBatchSize,
	rewriteRunName,
	rewrittenTypeKey,
	staleProjections,
	storageError,
	toSafeInteger,
} from "@lemol/framework/core";
import {
	DEFAULT_EVENTS_TABLE,
	type EventRow,
	EVENT_COLUMNS,
	installSchema,
	quoteIdentifier,
	toDataError,
	toPgStoredEvent,
	transactional,
} from "@lemol/framework/eventstore-pg";
import {
	DEFAULT_EVENT_REWRITES_TABLE,
	hashPayload,
} from "@lemol/framework/integrity";
import { Clock, Effect, type Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

/**
 * `rewriteEvents` on Postgres, the same on every driver: it speaks to
 * Effect's `SqlClient` alone. A subpath of its own, since its record's hash
 * is the integrity module's, and a store that never rewrites need not load
 * it.
 *
 * Each batch is one transaction of its own: it locks the run's row, so two
 * starts of one run take turns, reads the next events past the run's place
 * and locks them, runs the transform on each, then writes the payloads, the
 * records, the snapshot deletions and the new place. Appends insert rows and
 * never wait on the rows a batch holds; a write to one of those rows (an
 * archive, a tombstone, another rewrite) waits for that one batch.
 *
 * The transform runs inside the batch's transaction, so what it writes
 * through the client, as a protection does when it makes a key or keeps a
 * value apart, commits with the change or not at all.
 *
 * @module eventstore-pg/rewrite
 */

export interface PgRewriteTables {
	readonly eventsTable?: string | undefined;
	/** Where each change is recorded: see `DEFAULT_EVENT_REWRITES_TABLE`. */
	readonly rewritesTable?: string | undefined;
}

export type PgRewriteEventsOptions<E = never, R = never> = RewriteEventsOptions<
	E,
	R
> &
	PgRewriteTables;

/** Where each run of a rewrite keeps its place, beside its records. */
export const eventRewriteRunsTableName = (
	rewritesTable = DEFAULT_EVENT_REWRITES_TABLE,
): string => `${rewritesTable}_runs`;

const bareName = (name: string): string => name.split(".").at(-1) ?? name;

/**
 * The record of each change, in the columns `integrity-pg` reads: the event's
 * id, when, why, by whom, and the payload's hash before and after, never the
 * payload. Then the runs table: how far through the log each run has read,
 * how many events it has changed, and which types.
 */
export const makePgEventRewritesSql = (
	rewritesTable = DEFAULT_EVENT_REWRITES_TABLE,
): ReadonlyArray<string> => {
	const records = quoteIdentifier(rewritesTable);

	return [
		`CREATE TABLE IF NOT EXISTS ${records} (
    event_id UUID NOT NULL,
    rewritten_at TIMESTAMPTZ NOT NULL,
    reason TEXT NOT NULL,
    actor TEXT NOT NULL,
    payload_hash_before TEXT NOT NULL,
    payload_hash_after TEXT NOT NULL
  )`,
		`CREATE INDEX IF NOT EXISTS ${quoteIdentifier(`${bareName(rewritesTable)}_event_idx`)} ON ${records} (event_id)`,
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(eventRewriteRunsTableName(rewritesTable))} (
    run TEXT PRIMARY KEY,
    global_seq BIGINT NOT NULL,
    rewritten BIGINT NOT NULL,
    touched JSONB NOT NULL
  )`,
	];
};

/** Creates the rewrite tables if they are missing. Safe on every start. */
export const installPgEventRewrites = (
	options: Pick<PgRewriteTables, "rewritesTable"> = {},
): Effect.Effect<void, DataError, SqlClient> =>
	installSchema(makePgEventRewritesSql(options.rewritesTable));

interface RunRow {
	readonly global_seq: string;
	readonly rewritten: string;
	readonly touched: string;
}

interface RunState {
	readonly place: number;
	readonly rewritten: number;
	readonly touched: ReadonlyArray<RewrittenType>;
}

interface Change {
	readonly event: StoredEvent;
	readonly payload: string;
	readonly before: string;
	readonly after: string;
}

/** An event id Postgres can read as a `uuid`; another names no event. */
const uuidPattern =
	/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Rewrites the selected events' payloads on Postgres: see
 * `RewriteEventsOptions`. Each batch commits in a transaction of its own, so
 * dispatches go on between batches, and none waits on one unless it writes
 * to an event the batch holds.
 *
 * The run's place is a `global_seq`: an event appended while the run goes on
 * is read when its batch comes, and one whose transaction commits after the
 * run has passed its position is not. A transform that matters for new
 * events, such as a protection, is on the writers before the run starts.
 *
 * A batch deletes the snapshots of the aggregates it touches, but a load
 * that read the events before the batch committed can still write its
 * snapshot afterwards, from the old payloads. A redaction that must leave no
 * copy is followed by deleting that aggregate's snapshot, or by a later
 * write that supersedes it.
 */
export const rewritePgEvents = <E = never, R = never>(
	options: PgRewriteEventsOptions<E, R>,
): Effect.Effect<RewriteResult, E | DataError, R | SqlClient> =>
	Effect.gen(function* () {
		const sql = (yield* SqlClient).withoutTransforms();
		const eventsTable = options.eventsTable ?? DEFAULT_EVENTS_TABLE;
		const rewritesTable = options.rewritesTable ?? DEFAULT_EVENT_REWRITES_TABLE;
		const events = sql(eventsTable);
		const records = sql(rewritesTable);
		const runs = sql(eventRewriteRunsTableName(rewritesTable));
		const columns = sql.literal(EVENT_COLUMNS);
		const run = rewriteRunName(options);
		const batchSize = rewriteBatchSize(options.batchSize);
		const projections = options.projections ?? [];
		const snapshots = options.snapshots ?? {};
		const select: RewriteSelect = options.select;

		const decodeRun = (row: RunRow | undefined) =>
			Effect.try({
				try: (): RunState =>
					row === undefined
						? { place: 0, rewritten: 0, touched: [] }
						: {
								place: toSafeInteger(row.global_seq, "global_seq"),
								rewritten: toSafeInteger(row.rewritten, "rewritten"),
								touched: JSON.parse(
									row.touched,
								) as ReadonlyArray<RewrittenType>,
							},
				catch: (error) =>
					storageError(`Failed to read the place of rewrite ${run}`, error),
			});

		const runColumns = sql.literal(
			"global_seq::text AS global_seq, rewritten::text AS rewritten, touched::text AS touched",
		);

		/** The run's row, locked until the batch commits. */
		const lockRun = Effect.gen(function* () {
			yield* sql`
				INSERT INTO ${runs} (run, global_seq, rewritten, touched)
				VALUES (${run}, 0, 0, '[]'::jsonb)
				ON CONFLICT (run) DO NOTHING
			`;

			return yield* sql<RunRow>`
				SELECT ${runColumns} FROM ${runs} WHERE run = ${run} FOR UPDATE
			`;
		}).pipe(
			Effect.mapError(
				toDataError(`Failed to read the place of rewrite ${run}`),
			),
			Effect.flatMap(([row]) => decodeRun(row)),
		);

		const readRun = Effect.flatMap(
			sql<RunRow>`SELECT ${runColumns} FROM ${runs} WHERE run = ${run}`.pipe(
				Effect.mapError(
					toDataError(`Failed to read the place of rewrite ${run}`),
				),
			),
			([row]) => decodeRun(row),
		);

		// Selected by ids, the events are found once, in log order: a batch is
		// then the next of them past the place, read by position.
		const seqs: ReadonlyArray<number> | undefined =
			"eventIds" in select
				? yield* sql<{ readonly global_seq: string }>`
						SELECT ev.global_seq::text AS global_seq FROM ${events} AS ev
						WHERE ev.event_id IN (
							SELECT value::uuid FROM jsonb_array_elements_text(${JSON.stringify(
								select.eventIds.filter((id) => uuidPattern.test(id)),
							)}::text::jsonb)
						)
						ORDER BY ev.global_seq
					`.pipe(
						Effect.mapError(
							toDataError("Failed to find the events to rewrite"),
						),
						Effect.flatMap((rows) =>
							Effect.try({
								try: () =>
									rows.map((row) =>
										toSafeInteger(row.global_seq, "global_seq"),
									),
								catch: (error) =>
									storageError("Failed to find the events to rewrite", error),
							}),
						),
					)
				: undefined;

		const condition = () => {
			if ("aggregate" in select) {
				return sql`aggregate_type = ${select.aggregate.aggregateType}::text AND aggregate_id = ${select.aggregate.aggregateId}::text`;
			}

			if ("eventType" in select) {
				return select.aggregateType === undefined
					? sql`event_type = ${select.eventType}::text`
					: sql`event_type = ${select.eventType}::text AND aggregate_type = ${select.aggregateType}::text`;
			}

			if ("source" in select) {
				return sql`aggregate_type = ${select.source.aggregateType}::text`;
			}

			return sql`true`;
		};

		/** The next events past the place, locked until the batch commits. */
		const readBatch = (place: number) => {
			if (seqs !== undefined) {
				const next = seqs.filter((seq) => seq > place).slice(0, batchSize);

				if (next.length === 0) return Effect.succeed([]);

				return sql<EventRow>`
					SELECT ${columns} FROM ${events}
					WHERE global_seq IN (
						SELECT value::bigint FROM jsonb_array_elements_text(${JSON.stringify(next.map(String))}::text::jsonb)
					)
					ORDER BY global_seq
					FOR UPDATE
				`;
			}

			return sql<EventRow>`
				SELECT ${columns} FROM ${events}
				WHERE global_seq > ${place}::bigint AND ${condition()}
				ORDER BY global_seq
				LIMIT ${batchSize}
				FOR UPDATE
			`;
		};

		const changeOf = (
			event: StoredEvent,
		): Effect.Effect<Change | undefined, E | DataError, R> =>
			Effect.flatMap(answerOf(options.transform, event), (answer) =>
				Effect.try({
					try: (): Change | undefined => {
						if (answer === undefined) return undefined;

						const payload = JSON.stringify(answer);
						const before = hashPayload(event.payload);
						const after = hashPayload(JSON.parse(payload) as Schema.Json);

						return before === after
							? undefined
							: { event, payload, before, after };
					},
					catch: (error) =>
						storageError(
							`Failed to hash the payload of event ${event.eventId}`,
							error,
						),
				}),
			);

		/** One batch, committed: `undefined` once nothing is left past the place. */
		const step = transactional(
			sql,
			`Failed to write a batch of rewrite ${run}`,
		)(
			Effect.gen(function* () {
				const state = yield* lockRun;

				const rows = yield* readBatch(state.place).pipe(
					Effect.mapError(toDataError("Failed to read the events to rewrite")),
				);

				if (rows.length === 0) return undefined;

				const batch = yield* Effect.try({
					try: () => rows.map(toPgStoredEvent),
					catch: (error) =>
						storageError("Failed to read the events to rewrite", error),
				});

				const changes: Array<Change> = [];

				for (const event of batch) {
					const change = yield* changeOf(event);

					if (change !== undefined) changes.push(change);
				}

				const place = (batch[batch.length - 1] as StoredEvent).globalSeq;

				const touched = new Map(
					state.touched.map((type) => [rewrittenTypeKey(type), type]),
				);

				for (const { event } of changes) {
					const type = {
						aggregateType: event.aggregateType,
						eventType: event.eventType,
					};

					touched.set(rewrittenTypeKey(type), type);
				}

				const at = new Date(yield* Clock.currentTimeMillis).toISOString();

				if (changes.length > 0) {
					yield* sql`
						UPDATE ${events} AS ev SET payload = c.payload
						FROM jsonb_to_recordset(${JSON.stringify(
							changes.map((change) => ({
								global_seq: change.event.globalSeq,
								payload: JSON.parse(change.payload) as Schema.Json,
							})),
						)}::text::jsonb) AS c(global_seq bigint, payload jsonb)
						WHERE ev.global_seq = c.global_seq
					`.pipe(
						Effect.mapError(toDataError("Failed to rewrite the payloads")),
					);

					yield* sql`
						INSERT INTO ${records}
							(event_id, rewritten_at, reason, actor, payload_hash_before, payload_hash_after)
						SELECT r.event_id, ${at}::timestamptz, ${options.reason}::text, ${options.actor}::text,
							r.payload_hash_before, r.payload_hash_after
						FROM jsonb_to_recordset(${JSON.stringify(
							changes.map((change) => ({
								event_id: change.event.eventId,
								payload_hash_before: change.before,
								payload_hash_after: change.after,
							})),
						)}::text::jsonb) AS r(event_id uuid, payload_hash_before text, payload_hash_after text)
					`.pipe(Effect.mapError(toDataError("Failed to record the rewrites")));

					// One deletion per snapshots table, of every touched aggregate.
					const byTable = new Map<
						string,
						Map<string, { aggregate_type: string; aggregate_id: string }>
					>();

					for (const { event } of changes) {
						const table = snapshots[event.aggregateType];

						if (table === undefined) continue;

						const aggregates = byTable.get(table) ?? new Map();

						aggregates.set(
							JSON.stringify([event.aggregateType, event.aggregateId]),
							{
								aggregate_type: event.aggregateType,
								aggregate_id: event.aggregateId,
							},
						);
						byTable.set(table, aggregates);
					}

					for (const [table, aggregates] of byTable) {
						yield* sql`
							DELETE FROM ${sql(table)} AS s
							USING jsonb_to_recordset(${JSON.stringify([
								...aggregates.values(),
							])}::text::jsonb) AS t(aggregate_type text, aggregate_id text)
							WHERE s.aggregate_type = t.aggregate_type
								AND s.aggregate_id = t.aggregate_id
						`.pipe(
							Effect.mapError(
								toDataError("Failed to delete the touched snapshots"),
							),
						);
					}
				}

				const next: RunState = {
					place,
					rewritten: state.rewritten + changes.length,
					touched: [...touched.values()],
				};

				yield* sql`
					UPDATE ${runs}
					SET global_seq = ${next.place}::bigint,
						rewritten = ${next.rewritten}::bigint,
						touched = ${JSON.stringify(next.touched)}::text::jsonb
					WHERE run = ${run}
				`.pipe(
					Effect.mapError(
						toDataError(`Failed to keep the place of rewrite ${run}`),
					),
				);

				return next;
			}),
		);

		for (;;) {
			const done = yield* step;

			if (done === undefined) break;
		}

		const state = yield* readRun;

		return {
			rewritten: state.rewritten,
			stale: staleProjections(projections, state.touched),
		};
	});
