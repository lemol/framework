import {
	type FailureText,
	formatFailure,
	formattedFailure,
} from "@lemol/framework/core";
import { messageOwner } from "@lemol/framework/privacy";
import {
	Cause,
	Context,
	Duration,
	Effect,
	Latch,
	MutableRef,
	Predicate,
	Queue,
	RcMap,
	Schedule,
	type Scope,
} from "effect";
import * as PersistedQueue from "effect/persistence/PersistedQueue";
import { SqlClient } from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";
import { DEFAULT_QUEUE_TABLE } from "./scheduled";
import { messageSubjectsTableName } from "./subjects";

const CLEANUP_BATCH_SIZE = 1000;
// `DEFAULT_KEPT_VALUES_TABLE` of privacy-pg, which imports this module.
const DEFAULT_KEPT_VALUES_TABLE = "personal_values";
const DEAD_LETTER_TAG = "~effect/persistence/PersistedQueue/DeadLetter";

const PgQueueStoreSymbol = Symbol.for(
	"@lemol/framework/distributed-pg/PgQueueStore",
);

const DeliveryFailureSymbol = Symbol.for(
	"@lemol/framework/distributed-pg/DeliveryFailure",
);

export const isPgQueueStore = (
	value: unknown,
): value is PersistedQueue.PersistedQueueStore["Service"] & {
	readonly registerCleanup: (
		name: string,
		cleanup: (id: string) => Effect.Effect<void, unknown>,
	) => void;
	readonly exists: (
		name: string,
		id: string,
	) => Effect.Effect<boolean, SqlError>;
} => Predicate.isObject(value) && PgQueueStoreSymbol in value;

export interface DeliveryFailurePayload {
	readonly text: string | undefined;
	readonly cause: Cause.Cause<unknown>;
}

/**
 * Wraps a delivery callback failure so it cannot be mistaken for an internal
 * `PersistedQueue` decode `DeadLetter`, reuses one pre-formatted string across
 * persistence and logging, and keeps direct `PersistedQueue.layerStoreSql`
 * compositions safe via `formattedFailure`.
 */
export const makeDeliveryFailure = (
	cause: Cause.Cause<unknown>,
	text: string | undefined,
): Error => {
	const error = formattedFailure(text ?? Cause.pretty(cause));

	Object.defineProperty(error, DeliveryFailureSymbol, {
		value: { text, cause } satisfies DeliveryFailurePayload,
	});

	return error;
};

export const deliveryFailureFromCause = (
	cause: Cause.Cause<unknown>,
): DeliveryFailurePayload | undefined => {
	for (const reason of cause.reasons) {
		if (
			Cause.isFailReason(reason) &&
			Predicate.isObject(reason.error) &&
			DeliveryFailureSymbol in reason.error
		) {
			return (
				reason.error as {
					readonly [DeliveryFailureSymbol]: DeliveryFailurePayload;
				}
			)[DeliveryFailureSymbol];
		}
	}

	return undefined;
};

export const safeFormatFailure = (
	cause: Cause.Cause<unknown>,
	mode: FailureText,
): string => {
	try {
		return formatFailure(cause, mode);
	} catch (defect) {
		return formatFailure(Cause.die(defect), "safe");
	}
};

export const isolateHook = (
	run: () => Effect.Effect<unknown, unknown>,
): Effect.Effect<void> =>
	Effect.suspend(run).pipe(
		Effect.catchCause(() => Effect.void),
		Effect.asVoid,
	);

export interface PgQueueFailureBoundary {
	readonly failureText: FailureText;
	readonly onDecodeFailure?:
		| ((
				cause: Cause.Cause<unknown>,
				info: { readonly id: string; readonly attempts: number },
		  ) => Effect.Effect<unknown, unknown>)
		| undefined;
}

export const PgQueueFailureBoundary = Context.Reference<PgQueueFailureBoundary>(
	"@lemol/framework/distributed-pg/PgQueueFailureBoundary",
	{
		defaultValue: () => ({
			failureText: "full",
			onDecodeFailure: undefined,
		}),
	},
);

export interface PgQueueStoreConfig {
	readonly tableName?: string | undefined;
	readonly pollInterval?: Duration.Input | undefined;
	readonly lockRefreshInterval?: Duration.Input | undefined;
	readonly lockExpiration?: Duration.Input | undefined;
	readonly keptValuesTable?: string | undefined;
}

interface QueueRow {
	readonly sequence: number | string;
	readonly id: string;
	readonly element: string;
	attempts: number;
}

interface QueueState {
	maxAttempts: number;
	readonly nudge: Latch.Latch;
}

interface PersistedQueueDeadLetter {
	readonly _tag: typeof DEAD_LETTER_TAG;
	readonly cause: Cause.Cause<unknown>;
}

/**
 * A failure `PersistedQueue` takes for an element it could not decode: the
 * store sets it aside as failed at once, and the queue takes the next one.
 */
export const deadLetter = (
	cause: Cause.Cause<unknown>,
): PersistedQueueDeadLetter => ({ _tag: DEAD_LETTER_TAG, cause });

const isDeadLetter = (value: unknown): value is PersistedQueueDeadLetter =>
	Predicate.isTagged(value, DEAD_LETTER_TAG) &&
	Cause.isCause((value as { readonly cause?: unknown }).cause);

export const deadLetterFromCause = (
	cause: Cause.Cause<unknown>,
): PersistedQueueDeadLetter | undefined => {
	for (const reason of cause.reasons) {
		if (Cause.isFailReason(reason) && isDeadLetter(reason.error)) {
			return reason.error;
		}
	}

	return undefined;
};

const notifyDecodeFailure = (
	boundary: PgQueueFailureBoundary,
	cause: Cause.Cause<unknown>,
	info: { readonly id: string; readonly attempts: number },
): Effect.Effect<void> => {
	const onDecodeFailure = boundary.onDecodeFailure;

	if (onDecodeFailure === undefined) return Effect.void;

	return isolateHook(() => onDecodeFailure(cause, info));
};

const makeQueueStates = () => {
	const states = new Map<string, QueueState>();

	return {
		peek: (name: string) => states.get(name),
		get: (name: string): QueueState => {
			let state = states.get(name);

			if (state === undefined) {
				state = {
					maxAttempts: 2147483647,
					nudge: Latch.makeUnsafe(false),
				};
				states.set(name, state);
			}

			return state;
		},
	};
};

/**
 * Postgres-backed `PersistedQueueStore` that formats failure text at the
 * persistence boundary: `last_failure` receives the exact formatted string
 * without `Cause.pretty` wrapping, and decode failures dead-lettered by
 * `PersistedQueue` are formatted and reported to `onDecodeFailure` before
 * persisting.
 */
export const makePgQueueStore = Effect.fnUntraced(function* (
	options?: PgQueueStoreConfig,
): Effect.fn.Return<
	PersistedQueue.PersistedQueueStore["Service"],
	never,
	SqlClient | Scope.Scope
> {
	const sql = (yield* SqlClient).withoutTransforms();
	const tableName = options?.tableName ?? DEFAULT_QUEUE_TABLE;
	const tableNameSql = sql(tableName);
	const subjectsSql = sql(messageSubjectsTableName(tableName));
	const keptValuesTableName =
		options?.keptValuesTable ?? DEFAULT_KEPT_VALUES_TABLE;

	const keptValuesSql = sql(keptValuesTableName);

	const pollInterval = Duration.max(
		options?.pollInterval !== undefined
			? Duration.fromInputUnsafe(options.pollInterval)
			: Duration.millis(1000),
		Duration.millis(1),
	);

	const lockRefreshInterval = Duration.max(
		options?.lockRefreshInterval !== undefined
			? Duration.fromInputUnsafe(options.lockRefreshInterval)
			: Duration.seconds(30),
		Duration.millis(1),
	);

	const lockExpiration = Duration.max(
		options?.lockExpiration !== undefined
			? Duration.fromInputUnsafe(options.lockExpiration)
			: Duration.minutes(2),
		Duration.millis(1),
	);

	const workerId = crypto.randomUUID();
	const workerIdSql = sql.literal(`'${workerId}'`);
	const sqlNow = sql.literal("NOW()");

	const ackRetrySchedule = Schedule.min([
		Schedule.exponential(200, 1.5),
		Schedule.spaced(5000),
	]).pipe(Schedule.upTo({ duration: lockExpiration }));

	const secondsOffset = (seconds: number) => {
		const s = sql.literal(seconds.toString());

		return sql`${sqlNow} + INTERVAL '${s} seconds'`;
	};

	const secondsAgo = (seconds: number) =>
		secondsOffset(-Math.max(Math.ceil(seconds), 0));

	const secondsFromNow = (seconds: number) =>
		secondsOffset(Math.max(Math.ceil(seconds), 0));

	const expiresAt = secondsAgo(Duration.toSeconds(lockExpiration));
	const elementIds = new Set<number | string>();
	const cleanups = new Map<
		string,
		(id: string) => Effect.Effect<void, unknown>
	>();

	const refreshLocks = Effect.suspend(() => {
		if (elementIds.size === 0) return Effect.void;

		const ids = Array.from(elementIds);

		return sql`
			UPDATE ${tableNameSql}
			SET acquired_at = ${sqlNow}
			WHERE sequence IN (${sql.literal(ids.join(","))})
			AND acquired_by = ${workerIdSql}
		`;
	});

	const ack = <A, E>(
		statement: Effect.Effect<A, E>,
		sequences: ReadonlyArray<number | string>,
	): Effect.Effect<void> =>
		statement.pipe(
			Effect.retry(ackRetrySchedule),
			Effect.orDie,
			Effect.ensuring(
				Effect.sync(() => {
					for (const sequence of sequences) {
						elementIds.delete(sequence);
					}
				}),
			),
			Effect.asVoid,
		);

	const complete = (sequence: number | string, name: string, id: string) =>
		ack(
			sql.withTransaction(
				Effect.gen(function* () {
					const rows = yield* sql<{ readonly id: string }>`
					UPDATE ${tableNameSql}
					SET acquired_at = NULL, acquired_by = NULL, updated_at = ${sqlNow}, state = 'completed'
					WHERE sequence = ${sequence} AND acquired_by = ${workerIdSql}
					RETURNING id
				`;

					const cleanup = cleanups.get(name);

					if (rows.length > 0 && cleanup !== undefined) yield* cleanup(id);
				}),
			),
			[sequence],
		);

	const fail = (sequence: number | string, lastFailure: string) =>
		ack(
			sql`
				UPDATE ${tableNameSql}
				SET acquired_at = NULL, acquired_by = NULL, updated_at = ${sqlNow}, state = 'failed', last_failure = ${lastFailure}
				WHERE sequence = ${sequence}
				AND acquired_by = ${workerIdSql}
			`,
			[sequence],
		);

	const retry = (
		sequence: number | string,
		delay: Duration.Duration,
		lastFailure: string,
	) =>
		ack(
			sql`
				UPDATE ${tableNameSql}
				SET acquired_at = NULL, acquired_by = NULL, updated_at = ${sqlNow}, visible_at = ${secondsFromNow(Duration.toSeconds(delay))}, last_failure = ${lastFailure}
				WHERE sequence = ${sequence}
				AND acquired_by = ${workerIdSql}
			`,
			[sequence],
		);

	const interrupt = (ids: ReadonlyArray<number | string>) =>
		ack(
			sql`
				UPDATE ${tableNameSql}
				SET acquired_at = NULL, acquired_by = NULL, attempts = attempts - 1
				WHERE sequence IN (${sql.literal(ids.join(","))})
				AND acquired_by = ${workerIdSql}
			`,
			ids,
		);

	yield* refreshLocks.pipe(
		Effect.tapCause(Effect.logWarning),
		Effect.retry(Schedule.spaced(500)),
		Effect.schedule(Schedule.fixed(lockRefreshInterval)),
		Effect.annotateLogs({
			module: "@lemol/framework/distributed-pg",
			fiber: "refreshLocks",
		}),
		Effect.forkScoped,
	);

	const queueStates = makeQueueStates();

	const mailboxes = yield* RcMap.make({
		lookup: Effect.fnUntraced(function* (name: string) {
			const state = queueStates.get(name);
			const queue = yield* Queue.make<QueueRow>();
			const takers = MutableRef.make(0);
			const pollLatch = Latch.makeUnsafe();
			const takenLatch = Latch.makeUnsafe();
			const nudge = state.nudge;

			yield* Effect.addFinalizer(() =>
				Effect.flatMap(Queue.clear(queue), (elements) => {
					if (elements.length === 0) return Effect.void;

					return interrupt(Array.from(elements, (e) => e.sequence));
				}),
			);

			yield* Effect.suspend(
				() => sql`
					UPDATE ${tableNameSql}
					SET state = 'failed', acquired_at = NULL, acquired_by = NULL, updated_at = ${sqlNow},
						last_failure = COALESCE(last_failure, 'Lock expired after final attempt')
					WHERE queue_name = ${name}
					AND state = 'pending'
					AND attempts >= ${state.maxAttempts}
					AND (acquired_at IS NULL OR acquired_at < ${expiresAt})
				`,
			).pipe(
				Effect.tapCause(Effect.logWarning),
				Effect.ignore,
				Effect.schedule(Schedule.spaced(lockRefreshInterval)),
				Effect.forkScoped,
				Effect.interruptible,
			);

			const poll = (size: number) =>
				sql<QueueRow>`
					WITH cte AS (
						UPDATE ${tableNameSql}
						SET acquired_at = ${sqlNow}, acquired_by = ${workerIdSql}, attempts = attempts + 1
						WHERE sequence IN (
							SELECT sequence FROM ${tableNameSql}
							WHERE queue_name = ${name}
							AND state = 'pending'
							AND attempts < ${state.maxAttempts}
							AND visible_at <= ${sqlNow}
							AND (acquired_at IS NULL OR acquired_at < ${expiresAt})
							ORDER BY visible_at ASC, sequence ASC
							FOR UPDATE SKIP LOCKED
							LIMIT ${sql.literal(size.toString())}
						)
						RETURNING sequence, id, element, attempts, visible_at
					)
					SELECT sequence, id, element, attempts FROM cte
					ORDER BY visible_at ASC, sequence ASC
				`;

			yield* Effect.gen(function* () {
				for (;;) {
					yield* pollLatch.await;
					yield* Effect.yieldNow;
					nudge.closeUnsafe();

					const results =
						takers.current === 0 ? [] : yield* poll(takers.current);

					if (results.length === 0) {
						yield* Effect.race(Effect.sleep(pollInterval), nudge.await);
						continue;
					}

					takenLatch.closeUnsafe();

					for (const row of results) {
						row.attempts = Number(row.attempts);
						elementIds.add(row.sequence);
					}

					yield* Queue.offerAll(queue, results);
					yield* takenLatch.await;
					yield* Effect.yieldNow;
				}
			}).pipe(
				Effect.tapCause(Effect.logWarning),
				Effect.sandbox,
				Effect.retry(Schedule.spaced(500)),
				Effect.forkScoped,
			);

			return {
				queue,
				takers,
				pollLatch,
				takenLatch,
			};
		}),
		idleTimeToLive: Duration.seconds(30),
	});

	// A pruned message's kept-apart values go in the transaction that prunes
	// it, by owner and in one statement, whether or not this process made
	// its queue. A completed message's went when it completed, unless the
	// process that completed it never made the queue; a failed one keeps its
	// values until then.
	const deleteKeptValues = (
		pruned: ReadonlyArray<{ readonly queue_name: string; readonly id: string }>,
	) =>
		Effect.gen(function* () {
			if (pruned.length === 0) return;

			const [table] = yield* sql<{ readonly present: boolean }>`
				SELECT to_regclass(${keptValuesTableName}) IS NOT NULL AS present
			`;

			if (table?.present !== true) return;

			const owners = pruned.map((row) => messageOwner(row.queue_name, row.id));

			yield* sql`
				DELETE FROM ${keptValuesSql}
				WHERE owner IN (
					SELECT jsonb_array_elements_text(${JSON.stringify(owners)}::text::jsonb)
				)
			`;
		});

	const cleanupBatch = (state: string, seconds: number) =>
		sql.withTransaction(
			Effect.gen(function* () {
				const pruned = yield* sql<{
					readonly queue_name: string;
					readonly id: string;
				}>`
						WITH deleted_entries AS (
							DELETE FROM ${tableNameSql}
							WHERE sequence IN (
								SELECT sequence FROM ${tableNameSql}
								WHERE state = ${state} AND updated_at <= ${secondsAgo(seconds)}
								LIMIT ${sql.literal(String(CLEANUP_BATCH_SIZE))}
							)
							RETURNING queue_name, id
						), unindexed AS (
							DELETE FROM ${subjectsSql} AS x USING deleted_entries AS d
							WHERE x.queue_name = d.queue_name AND x.id = d.id
						)
						SELECT queue_name, id FROM deleted_entries
					`;

				yield* deleteKeptValues(pruned);

				return pruned.length;
			}),
		);

	const cleanupState = (state: string, timeToLive: Duration.Duration) =>
		cleanupBatch(state, Duration.toSeconds(timeToLive)).pipe(
			Effect.repeat({
				while: (deletedCount) => deletedCount === CLEANUP_BATCH_SIZE,
				schedule: Schedule.spaced(Duration.millis(10)),
			}),
		);

	const service = PersistedQueue.PersistedQueueStore.of({
		offer: ({ element, id, name }) =>
			Effect.catchCause(
				Effect.suspend(
					() => sql`
						INSERT INTO ${tableNameSql} (id, queue_name, element, state, attempts, visible_at, created_at, updated_at)
						VALUES (${id}, ${name}, ${JSON.stringify(element)}, 'pending', 0, ${sqlNow}, ${sqlNow}, ${sqlNow})
						ON CONFLICT (id, queue_name) DO NOTHING
					`,
				),
				(cause) =>
					Effect.fail(
						new PersistedQueue.PersistedQueueError({
							message: "Failed to offer element to persisted queue",
							cause,
						}),
					),
			).pipe(
				Effect.tap(() =>
					Effect.sync(() => {
						queueStates.peek(name)?.nudge.openUnsafe();
					}),
				),
				Effect.asVoid,
			),

		take: (takeOptions) =>
			Effect.flatMap(PgQueueFailureBoundary, (boundary) => {
				queueStates.get(takeOptions.name).maxAttempts = takeOptions.maxAttempts;

				const loop: Effect.Effect<
					{
						readonly id: string;
						readonly attempts: number;
						readonly element: unknown;
					},
					PersistedQueue.PersistedQueueError,
					Scope.Scope
				> = Effect.uninterruptibleMask((restore) =>
					RcMap.get(mailboxes, takeOptions.name).pipe(
						Effect.flatMap(({ pollLatch, queue, takenLatch, takers }) => {
							takers.current++;

							if (takers.current === 1) {
								pollLatch.openUnsafe();
							}

							return Effect.onExit(restore(Queue.take(queue)), () =>
								Effect.sync(() => {
									takers.current--;

									if (takers.current === 0) {
										pollLatch.closeUnsafe();
										takenLatch.openUnsafe();
									} else if (Queue.sizeUnsafe(queue) === 0) {
										takenLatch.openUnsafe();
									}
								}),
							);
						}),
						Effect.scoped,
						Effect.flatMap((element) => {
							let parsed: unknown;

							try {
								parsed = JSON.parse(element.element);
							} catch (defect) {
								const cause = Cause.die(defect);
								const info = {
									id: element.id,
									attempts: element.attempts,
								};

								const text = safeFormatFailure(cause, boundary.failureText);

								return Effect.andThen(
									Effect.ensuring(
										notifyDecodeFailure(boundary, cause, info),
										fail(element.sequence, text),
									),
									restore(loop),
								);
							}

							return Effect.as(
								Effect.addFinalizer((exit) => {
									if (exit._tag === "Success") {
										return complete(
											element.sequence,
											takeOptions.name,
											element.id,
										);
									}

									const delivery = deliveryFailureFromCause(exit.cause);

									if (delivery !== undefined) {
										const text =
											delivery.text ??
											safeFormatFailure(delivery.cause, boundary.failureText);

										if (element.attempts >= takeOptions.maxAttempts) {
											return fail(element.sequence, text);
										}

										return Effect.flatMap(
											takeOptions.retryDelay(element.attempts),
											(delay) => retry(element.sequence, delay, text),
										);
									}

									const dead = deadLetterFromCause(exit.cause);

									if (dead !== undefined) {
										const info = {
											id: element.id,
											attempts: element.attempts,
										};

										const text = safeFormatFailure(
											dead.cause,
											boundary.failureText,
										);

										return Effect.ensuring(
											notifyDecodeFailure(boundary, dead.cause, info),
											fail(element.sequence, text),
										);
									}

									if (Cause.hasInterruptsOnly(exit.cause)) {
										return interrupt([element.sequence]);
									}

									const text = safeFormatFailure(
										exit.cause,
										boundary.failureText,
									);

									if (element.attempts >= takeOptions.maxAttempts) {
										return fail(element.sequence, text);
									}

									return Effect.flatMap(
										takeOptions.retryDelay(element.attempts),
										(delay) => retry(element.sequence, delay, text),
									);
								}),
								{
									id: element.id,
									attempts: element.attempts,
									element: parsed,
								},
							);
						}),
					),
				);

				return loop;
			}),

		cleanup: ({ failedTimeToLive, timeToLive }) =>
			Effect.gen(function* () {
				yield* cleanupState("completed", timeToLive);

				if (failedTimeToLive !== undefined) {
					yield* cleanupState("failed", failedTimeToLive);
				}
			}).pipe(
				Effect.catchCause((cause) =>
					Effect.fail(
						new PersistedQueue.PersistedQueueError({
							message: "Failed to clean up persisted queue",
							cause,
						}),
					),
				),
			),
	});

	Object.defineProperty(service, PgQueueStoreSymbol, { value: true });
	Object.defineProperty(service, "exists", {
		value: (name: string, id: string) =>
			sql`SELECT 1 FROM ${tableNameSql} WHERE queue_name = ${name} AND id = ${id}`.pipe(
				Effect.map((rows) => rows.length > 0),
			),
	});
	Object.defineProperty(service, "registerCleanup", {
		value: (
			name: string,
			cleanup: (id: string) => Effect.Effect<void, unknown>,
		) => cleanups.set(name, cleanup),
	});

	return service;
});
