import {
	type DataError,
	MetricAttributes,
	Metrics,
	SpanAttributes,
	Spans,
	count,
	setSeconds,
	storageError,
} from "@lemol/framework/core";
import {
	DEFAULT_CHECKPOINTS_TABLE,
	DEFAULT_EVENTS_TABLE,
	type EventFilter,
	EventNotifications,
	type EventPosition,
	type Lag,
	type PgStoredEvent,
	comparePositions,
	describeBlocker,
	installSchema,
	isProjectionVersionBusy,
	makePgCheckpoints,
	makePgEventStoreReader,
	positionOf,
	quoteIdentifier,
	startPosition,
	toDataError,
	transactional,
} from "@lemol/framework/eventstore-pg";
import {
	Cause,
	Clock,
	Duration,
	Effect,
	Layer,
	Option,
	Pull,
	Schedule,
} from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { type SqlError, isSqlError } from "effect/sql/SqlError";

export const DEFAULT_DEAD_LETTERS_TABLE = "subscription_dead_letters";

/** Events a subscription gave up on, kept so they can be inspected and retried. */
export function makePgDeadLettersTableSql(
	tableName = DEFAULT_DEAD_LETTERS_TABLE,
): ReadonlyArray<string> {
	return [
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(tableName)} (
    subscription TEXT NOT NULL,
    event_id UUID NOT NULL,
    transaction_id XID8 NOT NULL,
    global_seq BIGINT NOT NULL,
    error TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    parked_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (subscription, event_id)
  )`,
	];
}

export const installPgSubscriptions = (
	options: { readonly deadLettersTable?: string | undefined } = {},
): Effect.Effect<void, DataError, SqlClient> =>
	installSchema(makePgDeadLettersTableSql(options.deadLettersTable));

export interface PgSubscriptionConfig<E, R> {
	/**
	 * Names the checkpoint; two subscriptions with one name are one consumer.
	 * With a `partition` in the filter the checkpoint is `partitionName` of
	 * this, so the lanes of one name each keep their own place.
	 */
	readonly name: string;
	/**
	 * Handles one event inside the transaction that advances the checkpoint.
	 * What it writes to this database therefore happens exactly once; anything
	 * it does elsewhere happens at least once and has to tolerate a repeat.
	 */
	readonly handle: (event: PgStoredEvent) => Effect.Effect<unknown, E, R>;
	readonly filter?: EventFilter | undefined;
	/**
	 * Asked first in every batch's transaction, before the checkpoint is
	 * claimed and before anything is written: when it resolves to false the
	 * batch handles nothing and the step is `closed`. A projector's version
	 * that has gone live inline closes its own subscription this way.
	 */
	readonly gate?: Effect.Effect<boolean, DataError> | undefined;
	/** Events per transaction. Defaults to 100. */
	readonly batchSize?: number | undefined;
	/** Where a subscription with no checkpoint yet begins. Defaults to the beginning. */
	readonly startFrom?: "beginning" | "end" | undefined;
	readonly eventsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
	readonly deadLettersTable?: string | undefined;
}

export type StepOutcome =
	/** A batch was handled; `caughtUp` is false when more is already waiting. */
	| {
			readonly status: "processed";
			readonly events: number;
			readonly caughtUp: boolean;
	  }
	/** Nothing final lies beyond the checkpoint. */
	| { readonly status: "idle" }
	/** Another consumer of this subscription is mid-batch. */
	| { readonly status: "busy" }
	/** The gate is shut: something else feeds what this would. */
	| { readonly status: "closed" };

export interface RunOptions {
	/**
	 * How long to wait for new events when no notification arrives. With a
	 * listener this is only the safety net; without one it is the latency.
	 * Defaults to one second.
	 */
	readonly pollInterval?: Duration.Input | undefined;
	/** Delay before retrying after a failure, by consecutive attempt. */
	readonly retrySchedule?: Schedule.Schedule<any, number> | undefined;
	/**
	 * Give up on an event after this many consecutive failures, record it as a
	 * dead letter and move on. Later events of the same aggregate are then
	 * handled without it, so leave this off — retry forever — for anything
	 * whose correctness depends on seeing every event, such as a read model.
	 */
	readonly deadLetterAfter?: number | undefined;
	/**
	 * How often to measure the subscription's lag and what holds the log back,
	 * for the `framework_subscription_lag_seconds` and
	 * `framework_horizon_age_seconds` gauges. Defaults to five seconds. An idle
	 * subscription measures when it next looks, so at most every
	 * `pollInterval`.
	 */
	readonly sampleInterval?: Duration.Input | undefined;
	/**
	 * Warn, naming what it waits for, once the subscription has been behind
	 * with events held back by an open transaction for this long, as its
	 * samples see it. Defaults to thirty seconds.
	 */
	readonly unsettledWarningAfter?: Duration.Input | undefined;
}

export interface DeadLetter {
	readonly subscription: string;
	readonly eventId: string;
	readonly position: EventPosition;
	readonly error: string;
	readonly attempts: number;
	readonly parkedAt: Date;
}

export type SubscriptionError<E> = Exclude<E, SqlError> | DataError;

/** The checkpoint a partition keeps: `orders#2/8` is lane 2 of 8. */
export const partitionName = (name: string, index: number, count: number) =>
	`${name}#${index}/${count}`;

export interface PgSubscription<E = never, R = never> {
	readonly name: string;
	/** Handles at most one batch, in one transaction. */
	readonly step: (
		batchSize?: number,
	) => Effect.Effect<StepOutcome, SubscriptionError<E>, R>;
	/**
	 * Handles everything that is final right now, without waiting; resolves to
	 * how many events. Events committed behind a transaction that is still open
	 * are not final yet and are left for later.
	 */
	readonly drain: Effect.Effect<number, SubscriptionError<E>, R>;
	/**
	 * Returns once everything committed before the call has been handled, by
	 * this consumer or another; resolves to how many events this one handled.
	 * This is the read-your-writes primitive: dispatch, catch up, then query. It
	 * waits for as long as an older transaction stays open.
	 */
	readonly catchUp: Effect.Effect<number, SubscriptionError<E>, R>;
	/**
	 * `catchUp`, to a position read earlier, such as the `tip` of the event
	 * store's reader. Inside a transaction that has written, read the target
	 * before the first write: the log is never final past the transaction's
	 * own id while it is open, so a tip read later may never be reached.
	 */
	readonly catchUpTo: (
		target: EventPosition,
	) => Effect.Effect<number, SubscriptionError<E>, R>;
	/** Follows the log until interrupted, surviving failures. */
	readonly run: (options?: RunOptions) => Effect.Effect<never, never, R>;
	readonly position: Effect.Effect<EventPosition, DataError>;
	/**
	 * How far behind the log this subscription is: the age of the first event
	 * its filter takes that it has not handled, and whether an open
	 * transaction is holding events back. Sets the
	 * `framework_subscription_lag_seconds` gauge.
	 */
	readonly lag: Effect.Effect<Lag, DataError>;
	/**
	 * Rewinds to the start of the log. `prepare` runs under the same lock, in
	 * the same transaction, so no consumer can handle an event between the
	 * cleanup and the rewind.
	 */
	readonly reset: <E2 = never, R2 = never>(
		prepare?: Effect.Effect<unknown, E2, R2>,
	) => Effect.Effect<void, SubscriptionError<E2>, R2>;
	readonly deadLetters: Effect.Effect<ReadonlyArray<DeadLetter>, DataError>;
	/** Handles a parked event again; resolves to false when it is not parked. */
	readonly retryDeadLetter: (
		eventId: string,
	) => Effect.Effect<boolean, SubscriptionError<E>, R>;
}

const defaultRetrySchedule = Schedule.min([
	Schedule.exponential("100 millis"),
	Schedule.spaced("30 seconds"),
]);

/**
 * A schedule keeps its state per run; a consumer's attempts span many, so the
 * schedule is replayed up to the attempt in question each time.
 */
const retryDelay = Effect.fnUntraced(function* (
	schedule: Schedule.Schedule<any, number>,
	attempts: number,
): Effect.fn.Return<Duration.Duration> {
	const step = yield* Schedule.toStep(schedule);
	let now = 0;
	let delay = Duration.zero;

	for (let attempt = 1; attempt <= attempts; attempt++) {
		const result = yield* Pull.catchDone(step(now, attempt), () =>
			Effect.succeed(undefined),
		);

		if (result === undefined) break;

		delay = result[1];
		now += Duration.toMillis(delay);
	}

	return delay;
});

interface ParkedRow {
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly version: number;
}

interface DeadLetterRow {
	readonly subscription: string;
	readonly event_id: string;
	readonly transaction_text: string;
	readonly global_seq: number | bigint | string;
	readonly error: string;
	readonly attempts: number;
	readonly parked_at: Date | string;
}

/**
 * A durable, ordered consumer of the event log.
 *
 * Each batch is one transaction that takes the checkpoint's row lock, handles
 * the events after it and moves it. That one lock is all the coordination
 * there is: any number of processes may run the same subscription, exactly one
 * handles a given batch, and when a process dies mid-batch the database drops
 * its lock and its work together, leaving the batch to whoever comes next.
 */
export const makePgSubscription = Effect.fnUntraced(function* <E, R>(
	config: PgSubscriptionConfig<E, R>,
): Effect.fn.Return<PgSubscription<E, R>, DataError, SqlClient> {
	const sql = (yield* SqlClient).withoutTransforms();

	const reader = yield* makePgEventStoreReader(
		config.eventsTable ?? DEFAULT_EVENTS_TABLE,
	);

	const checkpoints = yield* makePgCheckpoints(
		config.checkpointsTable ?? DEFAULT_CHECKPOINTS_TABLE,
	);

	const deadLetters = sql(
		config.deadLettersTable ?? DEFAULT_DEAD_LETTERS_TABLE,
	);

	const events = sql(config.eventsTable ?? DEFAULT_EVENTS_TABLE);
	const partition = config.filter?.partition;

	// A partition is a consumer of its own. Sharing a checkpoint, the first
	// lane to catch up would move it past the events the others have yet to see.
	const name = partition
		? partitionName(config.name, partition.index, partition.count)
		: config.name;

	const defaultBatchSize = config.batchSize ?? 100;
	const inTransaction = transactional(sql, `Subscription ${name} failed`);
	const metric = [MetricAttributes.subscription, name] as const;

	yield* checkpoints.ensure(
		name,
		config.startFrom === "end" ? yield* reader.horizon : startPosition,
	);

	/** The last event a handler was given, so a failure can be pinned on it. */
	let attempted: PgStoredEvent | undefined;

	const handle = (
		event: PgStoredEvent,
	): Effect.Effect<void, SubscriptionError<E>, R> =>
		Effect.suspend(() => {
			attempted = event;

			return config.handle(event) as Effect.Effect<unknown, E | SqlError, R>;
		}).pipe(
			Effect.catchIf(isSqlError, (error) =>
				Effect.fail(
					toDataError(`Subscription ${name} failed on event ${event.eventId}`)(
						error,
					),
				),
			),
			Effect.asVoid,
		) as Effect.Effect<void, SubscriptionError<E>, R>;

	/**
	 * A step, plus how far the log was known to be final when it ran, and
	 * whether more may become final without a notification saying so.
	 */
	const advance = (
		batchSize: number,
	): Effect.Effect<
		readonly [StepOutcome, EventPosition | undefined, boolean],
		SubscriptionError<E>,
		R
	> =>
		Effect.gen(function* () {
			// Look before locking: an idle poll then costs two reads and no
			// transaction id. The look ignores the filter on purpose — rows the
			// filter rejects still have to be stepped over.
			const current = yield* checkpoints.read(name);
			const ahead = yield* reader.readAll(current, { limit: 1 });

			if (ahead.events.length === 0) {
				return [{ status: "idle" }, ahead.next, !ahead.settled] as const;
			}

			return yield* inTransaction(
				Effect.gen(function* () {
					if (config.gate !== undefined && !(yield* config.gate)) {
						return [{ status: "closed" }, undefined, false] as const;
					}

					const claimed = yield* checkpoints.claim(name);

					if (claimed === undefined) {
						return [{ status: "busy" }, undefined, false] as const;
					}

					const batch = yield* reader.readAll(claimed, {
						limit: batchSize,
						filter: config.filter,
					});

					for (const event of batch.events) {
						yield* handle(event);
					}

					if (comparePositions(batch.next, claimed) > 0) {
						yield* checkpoints.write(name, batch.next);
					}

					return [
						{
							status: "processed",
							events: batch.events.length,
							caughtUp: batch.caughtUp,
						},
						batch.caughtUp ? batch.next : undefined,
						false,
					] as const;
				}),
			);
		}).pipe(
			Effect.tap(([outcome]) =>
				Effect.andThen(
					Effect.annotateCurrentSpan({
						[SpanAttributes.outcome]: outcome.status,
						[SpanAttributes.eventCount]:
							outcome.status === "processed" ? outcome.events : 0,
					}),
					outcome.status === "processed"
						? count(Metrics.eventsHandled, ...metric, outcome.events)
						: Effect.void,
				),
			),
			Effect.tapCause((cause) =>
				Cause.hasInterruptsOnly(cause)
					? Effect.void
					: count(Metrics.batchesFailed, ...metric),
			),
			Effect.withSpan(Spans.step, {
				attributes: { [SpanAttributes.subscription]: name },
			}),
		);

	const step = (
		batchSize = defaultBatchSize,
	): Effect.Effect<StepOutcome, SubscriptionError<E>, R> =>
		Effect.map(advance(batchSize), ([outcome]) => outcome);

	const catchUpTo = (
		target: EventPosition,
	): Effect.Effect<number, SubscriptionError<E>, R> =>
		Effect.gen(function* () {
			let handled = 0;

			while (true) {
				const [outcome, final] = yield* advance(defaultBatchSize);

				if (outcome.status === "processed") handled += outcome.events;

				if (outcome.status === "closed") return handled;

				if (final !== undefined && comparePositions(final, target) >= 0) {
					return handled;
				}

				// Either another consumer holds the batch, or an older transaction
				// is still open and the log is not final up to the target yet.
				if (outcome.status !== "processed" || outcome.caughtUp) {
					yield* Effect.sleep("5 millis");
				}
			}
		});

	const catchUp: Effect.Effect<
		number,
		SubscriptionError<E>,
		R
	> = Effect.flatMap(reader.tip, catchUpTo);

	const drain: Effect.Effect<number, SubscriptionError<E>, R> = Effect.gen(
		function* () {
			let handled = 0;

			while (true) {
				const outcome = yield* step();

				if (outcome.status === "busy") {
					yield* Effect.sleep("10 millis");
					continue;
				}

				if (outcome.status === "idle" || outcome.status === "closed") {
					return handled;
				}

				handled += outcome.events;

				if (outcome.caughtUp) return handled;
			}
		},
	);

	/**
	 * Records the event as a dead letter and steps past it — but only if it is
	 * still the next one, since another consumer may have handled it meanwhile.
	 */
	const park = Effect.fnUntraced(function* (
		event: PgStoredEvent,
		error: string,
		attempts: number,
	): Effect.fn.Return<boolean, DataError> {
		return yield* inTransaction(
			Effect.gen(function* () {
				if (config.gate !== undefined && !(yield* config.gate)) return false;

				const claimed = yield* checkpoints.claim(name);

				if (claimed === undefined) return false;

				const batch = yield* reader.readAll(claimed, {
					limit: 1,
					filter: config.filter,
				});

				if (batch.events[0]?.eventId !== event.eventId) return false;

				yield* sql`
					INSERT INTO ${deadLetters} (subscription, event_id, transaction_id, global_seq, error, attempts)
					VALUES (${name}, ${event.eventId}::text::uuid, ${event.transactionId.toString()}::text::xid8, ${event.globalSeq}, ${error}, ${attempts})
					ON CONFLICT (subscription, event_id) DO UPDATE
					SET error = excluded.error, attempts = excluded.attempts, parked_at = now()
				`;
				yield* checkpoints.write(name, positionOf(event));

				return true;
			}),
		);
	});

	const lag: Effect.Effect<Lag, DataError> = Effect.gen(function* () {
		const measured = yield* reader.lag(
			yield* checkpoints.read(name),
			config.filter,
		);

		yield* setSeconds(Metrics.lag, measured.behind, metric);

		return measured;
	}).pipe(
		Effect.withSpan("Subscription.lag", {
			attributes: { [SpanAttributes.subscription]: name },
		}),
	);

	const run = (options: RunOptions = {}): Effect.Effect<never, never, R> =>
		Effect.gen(function* () {
			const notifications = yield* EventNotifications;
			const pollInterval = options.pollInterval ?? "1 second";
			const retrySchedule = options.retrySchedule ?? defaultRetrySchedule;

			const sampleEvery = Duration.toMillis(
				Duration.fromInputUnsafe(options.sampleInterval ?? "5 seconds"),
			);

			const warnAfter = Duration.fromInputUnsafe(
				options.unsettledWarningAfter ?? "30 seconds",
			);

			let sampledAt = Number.NEGATIVE_INFINITY;
			/** Since when every sample found this subscription behind and held back. */
			let unsettledSince: number | undefined;
			let warnedAt: number | undefined;
			let failures = 0;
			/** Events still to take one at a time, to find the one that fails. */
			let isolating = 0;
			/** Consecutive looks that found events held back by an open transaction. */
			let pending = 0;
			/** Whether the gate was shut at the last look: then there is no lag to speak of. */
			let closed = false;

			/**
			 * Measures the lag, and what holds the log back. Once this
			 * subscription has been behind, with events held back, for
			 * `warnAfter`, a warning names what it waits for — again every
			 * `warnAfter` for as long as that lasts.
			 */
			const sample = Effect.gen(function* () {
				const measured = yield* lag;
				const blocker = yield* reader.horizonBlocker;
				const now = yield* Clock.currentTimeMillis;

				if (measured.settled || Duration.isZero(measured.behind)) {
					unsettledSince = undefined;
					warnedAt = undefined;

					return;
				}

				unsettledSince ??= now;

				const every = Duration.toMillis(warnAfter);

				if (
					blocker === undefined ||
					now - unsettledSince < every ||
					(warnedAt !== undefined && now - warnedAt < every)
				) {
					return;
				}

				warnedAt = now;

				yield* Effect.logWarning(
					`Subscription ${name} is ${Duration.format(measured.behind)} behind, waiting for ${describeBlocker(blocker)}: nothing committed after it reaches any consumer until it ends`,
				);
			}).pipe(
				Effect.catchCause((cause) =>
					Cause.hasInterruptsOnly(cause)
						? Effect.failCause(cause as Cause.Cause<never>)
						: Effect.logDebug(
								`Subscription ${name} could not measure its lag`,
								cause,
							),
				),
			);

			while (true) {
				const now = yield* Clock.currentTimeMillis;

				if (!closed && now - sampledAt >= sampleEvery) {
					sampledAt = now;
					yield* sample;
				}

				const seen = yield* notifications.count;
				const size = isolating > 0 ? 1 : defaultBatchSize;

				const [outcome, , heldBack] = yield* Effect.catchCause(
					advance(size),
					(cause) =>
						Cause.hasInterruptsOnly(cause)
							? Effect.failCause(cause as Cause.Cause<never>)
							: Effect.succeed([
									{ status: "failed", cause },
									undefined,
									false,
								] as const),
				);

				if (outcome.status === "failed") {
					// A projection version going live turned the batch away, which
					// passes: it is no reason to suspect, let alone park, an event.
					if (
						Option.exists(
							Cause.findErrorOption(outcome.cause),
							isProjectionVersionBusy,
						)
					) {
						yield* Effect.logDebug(
							`Subscription ${name} waits for a projection version going live`,
						);
						yield* Effect.sleep("10 millis");
						continue;
					}

					failures += 1;

					const culprit = attempted;
					const single = size === 1;

					isolating = Math.max(isolating, defaultBatchSize);

					yield* Effect.logWarning(
						`Subscription ${name} failed (attempt ${failures})`,
						outcome.cause,
					);

					if (
						single &&
						culprit !== undefined &&
						options.deadLetterAfter !== undefined &&
						failures >= options.deadLetterAfter
					) {
						const parked = yield* park(
							culprit,
							Cause.pretty(outcome.cause),
							failures,
						).pipe(
							Effect.catchCause((cause) =>
								Cause.hasInterruptsOnly(cause)
									? Effect.failCause(cause as Cause.Cause<never>)
									: Effect.as(
											Effect.logWarning(
												`Subscription ${name} could not park event ${culprit.eventId}`,
												cause,
											),
											false,
										),
							),
						);

						if (parked) {
							yield* count(Metrics.deadLetters, ...metric);
							yield* Effect.logError(
								`Subscription ${name} parked event ${culprit.eventId} after ${failures} attempts`,
							);
							failures = 0;
							continue;
						}
					}

					yield* Effect.sleep(yield* retryDelay(retrySchedule, failures));
					continue;
				}

				failures = 0;
				closed = outcome.status === "closed";

				if (outcome.status === "processed") {
					isolating = Math.max(0, isolating - Math.max(outcome.events, 1));

					// Look again even when caught up: the look, unlike the batch, is
					// made outside a transaction and can tell an empty log from one
					// whose next events are held back.
					continue;
				}

				// Events committed behind a transaction that is still open become
				// readable when it ends, and its end notifies nobody: look again
				// soon, backing off for as long as it stays open.
				pending = heldBack ? pending + 1 : 0;

				yield* Effect.race(
					notifications.changedSince(seen),
					Effect.sleep(
						pending === 0
							? pollInterval
							: Duration.min(
									Duration.fromInputUnsafe(pollInterval),
									Duration.millis(2 ** Math.min(pending, 12)),
								),
					),
				);
			}
		}).pipe(
			Effect.annotateLogs({
				module: "@lemol/framework/utils-pg",
				subscription: name,
			}),
		) as Effect.Effect<never, never, R>;

	const reset = <E2 = never, R2 = never>(
		prepare?: Effect.Effect<unknown, E2, R2>,
	): Effect.Effect<void, SubscriptionError<E2>, R2> =>
		inTransaction(
			Effect.gen(function* () {
				yield* checkpoints.ensure(name);
				yield* checkpoints.claimWaiting(name);

				if (prepare) yield* prepare;

				yield* sql`DELETE FROM ${deadLetters} WHERE subscription = ${name}`;
				yield* checkpoints.write(name, startPosition);
			}),
		);

	const listDeadLetters = sql<DeadLetterRow>`
		SELECT subscription, event_id::text AS event_id, transaction_id::text AS transaction_text, global_seq, error, attempts, parked_at
		FROM ${deadLetters} WHERE subscription = ${name}
		ORDER BY transaction_id, global_seq
	`.pipe(
		Effect.mapError(toDataError(`Failed to read dead letters of ${name}`)),
		Effect.map((rows) =>
			rows.map((row): DeadLetter => ({
				subscription: row.subscription,
				eventId: row.event_id,
				position: {
					transactionId: BigInt(row.transaction_text),
					globalSeq: Number(row.global_seq),
				},
				error: row.error,
				attempts: row.attempts,
				parkedAt: new Date(row.parked_at),
			})),
		),
	);

	const retryDeadLetter = (
		eventId: string,
	): Effect.Effect<boolean, SubscriptionError<E>, R> =>
		inTransaction(
			Effect.gen(function* () {
				const parked = yield* sql<ParkedRow>`
					SELECT e.aggregate_type, e.aggregate_id, e.version
					FROM ${deadLetters} d JOIN ${events} e ON e.event_id = d.event_id
					WHERE d.subscription = ${name} AND d.event_id = ${eventId}::text::uuid
					FOR UPDATE OF d SKIP LOCKED
				`;

				const row = parked[0];

				if (!row) return false;

				const stream = yield* reader.readStream(
					row.aggregate_type,
					row.aggregate_id,
					row.version - 1,
				);

				const event = stream[0];

				if (event?.eventId !== eventId) {
					return yield* Effect.fail(
						storageError(`Dead letter ${eventId} has no event`, undefined),
					);
				}

				yield* handle(event);
				yield* sql`DELETE FROM ${deadLetters} WHERE subscription = ${name} AND event_id = ${eventId}::text::uuid`;

				return true;
			}),
		);

	return {
		name,
		step,
		drain,
		catchUp,
		catchUpTo,
		run,
		reset,
		position: checkpoints.read(name),
		lag,
		deadLetters: listDeadLetters,
		retryDeadLetter,
	};
});

/**
 * Runs a subscription for as long as the layer lives. Put it in every
 * instance of a service: they take turns, and any one of them is enough.
 */
export const layerPgSubscription = <E, R>(
	config: PgSubscriptionConfig<E, R>,
	options?: RunOptions,
): Layer.Layer<never, DataError, R | SqlClient> =>
	Layer.effectDiscard(
		Effect.gen(function* () {
			const subscription = yield* makePgSubscription(config);

			yield* Effect.forkScoped(subscription.run(options));
		}),
	);
