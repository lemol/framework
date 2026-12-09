import { type FailureText, formatFailure } from "@lemol/framework/core";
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
import { DEFAULT_QUEUE_TABLE } from "./scheduled";

const CLEANUP_BATCH_SIZE = 1000;
const DEAD_LETTER_TAG = "~effect/persistence/PersistedQueue/DeadLetter";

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

const isDeadLetter = (value: unknown): value is PersistedQueueDeadLetter =>
	Predicate.isTagged(value, DEAD_LETTER_TAG) &&
	Cause.isCause((value as { readonly cause?: unknown }).cause);

const deadLetterFromCause = (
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

	return onDecodeFailure(cause, info).pipe(
		Effect.catchCause((hookCause) =>
			Cause.hasInterruptsOnly(hookCause)
				? Effect.failCause(hookCause as Cause.Cause<never>)
				: Effect.void,
		),
		Effect.asVoid,
	);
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

	const complete = (sequence: number | string) =>
		ack(
			sql`
				UPDATE ${tableNameSql}
				SET acquired_at = NULL, acquired_by = NULL, updated_at = ${sqlNow}, state = 'completed'
				WHERE sequence = ${sequence}
				AND acquired_by = ${workerIdSql}
			`,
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

	const cleanupBatch = (state: string, seconds: number) =>
		sql<{ readonly count: number }>`
			WITH deleted_entries AS (
				DELETE FROM ${tableNameSql}
				WHERE sequence IN (
					SELECT sequence FROM ${tableNameSql}
					WHERE state = ${state} AND updated_at <= ${secondsAgo(seconds)}
					LIMIT ${sql.literal(String(CLEANUP_BATCH_SIZE))}
				)
				RETURNING 1
			)
			SELECT COUNT(*)::INT AS count FROM deleted_entries
		`.pipe(Effect.map((rows) => rows[0]?.count ?? 0));

	const cleanupState = (state: string, timeToLive: Duration.Duration) =>
		cleanupBatch(state, Duration.toSeconds(timeToLive)).pipe(
			Effect.repeat({
				while: (deletedCount) => deletedCount === CLEANUP_BATCH_SIZE,
				schedule: Schedule.spaced(Duration.millis(10)),
			}),
		);

	return PersistedQueue.PersistedQueueStore.of({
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

								const text = formatFailure(cause, boundary.failureText);

								return Effect.andThen(
									Effect.andThen(
										notifyDecodeFailure(boundary, cause, info),
										fail(element.sequence, text),
									),
									restore(loop),
								);
							}

							return Effect.as(
								Effect.addFinalizer((exit) => {
									if (exit._tag === "Success") {
										return complete(element.sequence);
									}

									const dead = deadLetterFromCause(exit.cause);

									if (dead !== undefined) {
										const info = {
											id: element.id,
											attempts: element.attempts,
										};

										const text = formatFailure(
											dead.cause,
											boundary.failureText,
										);

										return Effect.andThen(
											notifyDecodeFailure(boundary, dead.cause, info),
											fail(element.sequence, text),
										);
									}

									if (Cause.hasInterruptsOnly(exit.cause)) {
										return interrupt([element.sequence]);
									}

									const text = formatFailure(exit.cause, boundary.failureText);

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
});
