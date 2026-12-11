import {
	type DataError,
	type FailureText,
	MetricAttributes,
	Metrics,
	SpanAttributes,
	Spans,
	type SubscriptionRemoved,
	aggregateIdFormatterOf,
	bindConsumerPrivacy,
	checkConsumerPrivacy,
	type ConsumerUnderPrivacy,
	consumerUnderPrivacy,
	count,
	formatFailure,
	isSubscriptionRemoved,
	setSeconds,
	storageError,
	subscriptionRemoved,
} from "@lemol/framework/core";
import {
	DEFAULT_CHECKPOINTS_TABLE,
	type CheckpointState,
	DEFAULT_EVENTS_TABLE,
	type EventFilter,
	EventNotifications,
	type EventPosition,
	type Lag,
	type PgCheckpoints,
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
	Predicate,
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

export const DEFAULT_PARKED_AGGREGATES_TABLE = "subscription_parked_aggregates";

/**
 * Aggregates a subscription set aside: from `version` on, their events wait in
 * the log, unhandled, until they are retried.
 */
export function makePgParkedAggregatesTableSql(
	tableName = DEFAULT_PARKED_AGGREGATES_TABLE,
): ReadonlyArray<string> {
	return [
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(tableName)} (
    subscription TEXT NOT NULL,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    event_id UUID NOT NULL,
    error TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    parked_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (subscription, aggregate_type, aggregate_id)
  )`,
	];
}

/**
 * Fails, naming what makes it, when the parked-aggregates table is missing.
 * A store whose migrations made only the dead letters, before there were
 * parked aggregates, lacks it: refusing where a subscription is made says so
 * at deploy, where a batch failing on it would only retry. Such a store also
 * lacks the checkpoint columns and the projection versions that came with
 * it, so the message names everything the upgrade needs, not only this.
 */
const requireParkedAggregates = (
	sql: SqlClient,
	table: string,
	who: string,
): Effect.Effect<void, DataError> =>
	sql<{ readonly found: boolean }>`
		SELECT to_regclass(${quoteIdentifier(table)}) IS NOT NULL AS found
	`.pipe(
		Effect.mapError(toDataError(`Failed to find ${table}`)),
		Effect.flatMap(([found]) =>
			found?.found
				? Effect.void
				: Effect.fail(
						storageError(
							`${who} needs the table ${table}, and a store made before it lacks checkpoint columns and projection versions too: run installPgEventStore and installPgSubscriptions, or add migrations from makePgCheckpointsTableSql, makePgProjectionVersionsTableSql and makePgParkedAggregatesTableSql`,
							undefined,
						),
					),
		),
	);

export const installPgSubscriptions = (
	options: {
		readonly deadLettersTable?: string | undefined;
		readonly parkedAggregatesTable?: string | undefined;
	} = {},
): Effect.Effect<void, DataError, SqlClient> =>
	installSchema([
		...makePgDeadLettersTableSql(options.deadLettersTable),
		...makePgParkedAggregatesTableSql(options.parkedAggregatesTable),
	]);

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
	/**
	 * Readies a batch before any of it is handled, in the same transaction,
	 * and answers the handler for its events: a projector decodes the page's
	 * payloads here with one `decodeMany`. `handle` still serves what is
	 * handled on its own, such as a retry.
	 */
	readonly prepare?:
		| ((
				events: ReadonlyArray<PgStoredEvent>,
		  ) => Effect.Effect<
				(event: PgStoredEvent) => Effect.Effect<unknown, E, R>,
				E,
				R
		  >)
		| undefined;
	/**
	 * Runs after events handled out of their place in the log — a parked
	 * aggregate's retry, a dead letter's — in the same transaction, with the
	 * position the checkpoint stands at: everything up to it was handled
	 * before them. A projector forgets again here every subject they name
	 * whose marker it has already passed.
	 */
	readonly late?:
		| ((
				events: ReadonlyArray<PgStoredEvent>,
				upTo: EventPosition,
		  ) => Effect.Effect<unknown, E, R>)
		| undefined;
	/**
	 * Which events it handles. Kept with the checkpoint when the subscription
	 * is made, so `listPgSubscriptions` can count what it is behind: the last
	 * instance to make it is the one that counts.
	 */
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
	readonly parkedAggregatesTable?: string | undefined;
	/**
	 * The consumer as the preset in force when it was built holds it, made
	 * by `projectionUnderPrivacy` or `consumerUnderPrivacy`, which register
	 * it: a projector or a process manager passes its own. Left out, the
	 * subscription registers itself as a consumer of its filter's aggregate
	 * types — of every source, with no filter — each held as declared unless
	 * a repository under the preset says otherwise.
	 */
	readonly privacy?: ConsumerUnderPrivacy | undefined;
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
	| { readonly status: "closed" }
	/** Someone paused it, from this instance or another, until it is resumed. */
	| { readonly status: "paused" };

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
	 * Give up on an event after this many consecutive failures and move on,
	 * parking what `park` says.
	 */
	readonly deadLetterAfter?: number | undefined;
	/**
	 * What `deadLetterAfter` parks. `"event"`, the default, records the event
	 * as a dead letter, and later events of the same aggregate are handled
	 * without it: leave `deadLetterAfter` off for anything whose correctness
	 * depends on seeing every event. `"aggregate"` parks the event's aggregate
	 * instead: its events, from the one that failed, are set aside in order,
	 * unhandled, until `retryParked`, while every other aggregate goes on. A
	 * read model can use that, unless it joins across aggregates: what it
	 * derives from a parked one is stale until the retry.
	 *
	 * Turn it on only once every instance that runs the subscription knows
	 * it: one that does not would handle a parked aggregate's later events,
	 * and the retry would apply them again.
	 */
	readonly park?: "event" | "aggregate" | undefined;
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
	 * with its next unhandled event held back by an open transaction for this
	 * long, as its samples see it. Defaults to thirty seconds.
	 */
	readonly unsettledWarningAfter?: Duration.Input | undefined;
	/**
	 * What is kept about a failure in `subscription_checkpoints.last_error`,
	 * `subscription_dead_letters.error`, `subscription_parked_aggregates.error`
	 * and the subscription's log lines.
	 *
	 * Defaults to `"full"` (`Cause.pretty`), or, under a preset, to the
	 * preset's for a consumer of a declared source. A consumer of protected
	 * data left on `"full"` can still store values from a driver's error or
	 * a handler's message; pass `"safe"` or a custom formatter to keep
	 * values out.
	 */
	readonly failureText?: FailureText | undefined;
	/**
	 * Why `failureText` is weaker than the preset in force asks: required
	 * for it under a preset, and listed by `describePrivacy` with it.
	 */
	readonly failureTextReason?: string | undefined;
	/**
	 * Called with the full failure `cause` and the event that failed (when
	 * known) on each failed attempt, so the application can report it to a sink
	 * its own rules allow while keeping stored and logged text `"safe"`.
	 */
	readonly onFailure?:
		| ((
				cause: Cause.Cause<unknown>,
				event: PgStoredEvent | undefined,
		  ) => Effect.Effect<unknown, unknown>)
		| undefined;
}

export interface DeadLetter {
	readonly subscription: string;
	readonly eventId: string;
	readonly position: EventPosition;
	readonly error: string;
	readonly attempts: number;
	readonly parkedAt: Date;
}

/** An aggregate a subscription set aside, with the events that wait for it. */
export interface ParkedAggregate {
	readonly subscription: string;
	readonly aggregateType: string;
	readonly aggregateId: string;
	/** The version of the event that failed: from there on, its events wait. */
	readonly version: number;
	readonly eventId: string;
	readonly error: string;
	readonly attempts: number;
	/**
	 * Its events the subscription has set aside so far, the one that failed
	 * among them: those its filter takes, up to the checkpoint.
	 */
	readonly waiting: number;
	readonly parkedAt: Date;
}

export type SubscriptionError<E> = Exclude<E, SqlError> | DataError;

/** What a catch-up fails with when it cannot get there: the subscription is paused. */
export interface SubscriptionPaused {
	readonly _tag: "SubscriptionPaused";
	readonly message: string;
	readonly subscription: string;
}

export const subscriptionPaused = (
	subscription: string,
): SubscriptionPaused => ({
	_tag: "SubscriptionPaused",
	message: `Subscription ${subscription} is paused and will not catch up until it is resumed`,
	subscription,
});

/**
 * Fails with `SubscriptionPaused` for the first of them that is paused, and
 * with `SubscriptionRemoved` for the first whose checkpoint is gone. Run
 * under their locks, before anything is emptied: a rebuild that cannot catch
 * up has no business clearing the model first.
 */
export const refusePaused = (
	subscriptions: ReadonlyArray<
		Pick<PgSubscription<any, any>, "name" | "isPaused">
	>,
): Effect.Effect<void, SubscriptionPaused | SubscriptionRemoved | DataError> =>
	Effect.forEach(
		subscriptions,
		(subscription) =>
			Effect.flatMap(subscription.isPaused, (paused) =>
				paused
					? Effect.fail(subscriptionPaused(subscription.name))
					: Effect.void,
			),
		{ discard: true },
	);

export const isSubscriptionPaused = (
	error: unknown,
): error is SubscriptionPaused =>
	Predicate.isTagged(error, "SubscriptionPaused");

// Lives in core so every store shares it; re-exported here because Postgres
// consumers already import it from `@lemol/framework/utils-pg`.
export {
	type SubscriptionRemoved,
	isSubscriptionRemoved,
	subscriptionRemoved,
} from "@lemol/framework/core";

/**
 * Takes each one's checkpoint lock, in their order, for the rest of the
 * caller's transaction, and fails with `SubscriptionRemoved` for the first
 * whose checkpoint is gone. It makes none again: a rebuild runs it before its
 * reset, and `goLive` before it makes its lanes, either of which would. A `retire` that comes after waits for the caller to
 * commit; one that deletes several rows at once may take them in another
 * order and end in a deadlock, which Postgres resolves by failing one of
 * the two.
 */
export const refuseRemoved = (
	checkpoints: PgCheckpoints,
	subscriptions: ReadonlyArray<Pick<PgSubscription<any, any>, "name">>,
): Effect.Effect<void, SubscriptionRemoved | DataError> =>
	Effect.forEach(
		subscriptions,
		(subscription) =>
			Effect.flatMap(checkpoints.claimWaiting(subscription.name), (position) =>
				position === undefined
					? Effect.fail(subscriptionRemoved(subscription.name))
					: Effect.void,
			),
		{ discard: true },
	);

/** A subscription as an operator sees it, from any instance. */
export interface SubscriptionStatus {
	/** The checkpoint's name: a partition's is `partitionName` of its subscription's. */
	readonly name: string;
	readonly position: EventPosition;
	readonly paused: boolean;
	/**
	 * Whether its gate was shut when a consumer last looked: something else
	 * feeds what it would, as the command bus does a projection version gone
	 * live inline. It owes nothing then, and is not counted behind.
	 */
	readonly closed: boolean;
	/** Committed events past its position that it has yet to handle. */
	readonly behind: number;
	/** Batches that failed, on any instance, since a consumer last got through. */
	readonly failures: number;
	/** What the last of those failures said. */
	readonly lastError: string | undefined;
	/** Events it gave up on, waiting in the dead letters. */
	readonly deadLetters: number;
	/** Aggregates it set aside, whose events wait for `retryParked`. */
	readonly parkedAggregates: number;
	/** When its position last moved. */
	readonly updatedAt: Date;
}

/** The checkpoint a partition keeps: `orders#2/8` is lane 2 of 8. */
export const partitionName = (name: string, index: number, count: number) =>
	`${name}#${index}/${count}`;

export interface PgSubscription<E = never, R = never> {
	readonly name: string;
	/**
	 * Handles at most one batch, in one transaction. Fails with
	 * `SubscriptionRemoved` once its checkpoint is gone, as does everything
	 * that steps: `drain`, `catchUp` and `catchUpTo`.
	 */
	readonly step: (
		batchSize?: number,
	) => Effect.Effect<
		StepOutcome,
		SubscriptionError<E> | SubscriptionRemoved,
		R
	>;
	/**
	 * Handles everything that is final right now, without waiting; resolves to
	 * how many events. Events committed behind a transaction that is still open
	 * are not final yet and are left for later.
	 */
	readonly drain: Effect.Effect<
		number,
		SubscriptionError<E> | SubscriptionRemoved,
		R
	>;
	/**
	 * Returns once everything committed before the call has been handled, by
	 * this consumer or another; resolves to how many events this one handled.
	 * This is the read-your-writes primitive: dispatch, catch up, then query. It
	 * waits for as long as an older transaction stays open. A paused
	 * subscription will not get there, so it fails with `SubscriptionPaused`.
	 */
	readonly catchUp: Effect.Effect<
		number,
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	>;
	/**
	 * `catchUp`, to a position read earlier, such as the `tip` of the event
	 * store's reader. Inside a transaction that has written, read the target
	 * before the first write: the log is never final past the transaction's
	 * own id while it is open, so a tip read later may never be reached.
	 */
	readonly catchUpTo: (
		target: EventPosition,
	) => Effect.Effect<
		number,
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	>;
	/**
	 * Stops every consumer of this subscription, on every instance, until it
	 * is resumed: `step` handles nothing and says `paused`, `run` waits.
	 * Kept with the checkpoint, so it outlives every process. It waits for a
	 * batch in flight; once it returns, nothing more is handled. Fails with
	 * `SubscriptionRemoved` once its checkpoint is gone, which it never makes
	 * again; so do `resume` and `isPaused`.
	 */
	readonly pause: Effect.Effect<void, DataError | SubscriptionRemoved>;
	/**
	 * Lets the consumers go on from where they stood. A running one notices
	 * when it next looks: at the next event, or within its `pollInterval`.
	 */
	readonly resume: Effect.Effect<void, DataError | SubscriptionRemoved>;
	/** Whether it is paused right now, as every instance sees it. */
	readonly isPaused: Effect.Effect<boolean, DataError | SubscriptionRemoved>;
	/**
	 * Where it stands, as any instance can tell: its position, how many
	 * events it is behind, whether it is paused, how its handler has been
	 * failing and what it parked. Counting what it is behind scans the log past
	 * its position, so this is for looking, not for every batch. Fails with
	 * `SubscriptionRemoved` once its checkpoint is gone, as do `position`,
	 * `lag` and `parked`: none of them stands for the start of the log.
	 */
	readonly status: Effect.Effect<
		SubscriptionStatus,
		DataError | SubscriptionRemoved
	>;
	/**
	 * Follows the log until interrupted, surviving failures. Without its
	 * checkpoint it handles nothing, says so once and looks again every
	 * `pollInterval`, going on if the checkpoint is made again.
	 */
	readonly run: (options?: RunOptions) => Effect.Effect<never, never, R>;
	readonly position: Effect.Effect<
		EventPosition,
		DataError | SubscriptionRemoved
	>;
	/**
	 * How far behind the log this subscription is: the age of the first event
	 * its filter takes that it has not handled, and whether an open
	 * transaction is holding events back. Sets the
	 * `framework_subscription_lag_seconds` gauge. With its gate shut, as
	 * `status` says `closed`, it owes nothing and is not behind. Without a
	 * checkpoint it leaves the gauge alone and fails with `SubscriptionRemoved`.
	 */
	readonly lag: Effect.Effect<Lag, DataError | SubscriptionRemoved>;
	/**
	 * Rewinds to the start of the log. `prepare` runs under the same lock, in
	 * the same transaction, so no consumer can handle an event between the
	 * cleanup and the rewind. A checkpoint that is gone is made again, at the
	 * start: this is how a removed subscription is brought back on purpose. A
	 * projector's `rebuild` refuses one instead.
	 */
	readonly reset: <E2 = never, R2 = never>(
		prepare?: Effect.Effect<unknown, E2, R2>,
	) => Effect.Effect<void, SubscriptionError<E2>, R2>;
	readonly deadLetters: Effect.Effect<ReadonlyArray<DeadLetter>, DataError>;
	/**
	 * Handles a parked event again; resolves to false when it is not parked.
	 * A retry takes the subscription's archive policy: with the default
	 * filter an archived event is skipped and the retry reports false,
	 * leaving the letter for an opted-in retry, which handles it. Refused
	 * with `SubscriptionPaused` while the subscription is paused, and with
	 * `SubscriptionRemoved` once its checkpoint is gone.
	 */
	readonly retryDeadLetter: (
		eventId: string,
	) => Effect.Effect<
		boolean,
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	>;
	/** The aggregates it set aside, oldest first, with how many events wait. */
	readonly parked: Effect.Effect<
		ReadonlyArray<ParkedAggregate>,
		DataError | SubscriptionRemoved
	>;
	/**
	 * Handles a parked aggregate's waiting events, in version order, in one
	 * transaction under the checkpoint's lock, and unparks it; resolves to
	 * false when it is not parked in this subscription — with partitions, in
	 * this lane — and when everything waiting is archived under the default
	 * filter, when it stays parked for an opted-in retry. A retry takes the
	 * subscription's archive policy: with the default filter archived events
	 * are stepped over, and an opted-in retry handles them. If one fails,
	 * nothing is applied and it stays parked.
	 * Refused with `SubscriptionPaused` while the subscription is paused, and
	 * with `SubscriptionRemoved` once its checkpoint is gone.
	 */
	readonly retryParked: (
		aggregateType: string,
		aggregateId: string,
	) => Effect.Effect<
		boolean,
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	>;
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
	readonly archived: boolean;
}

interface ParkedAggregateRow {
	readonly subscription: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly version: number;
	readonly event_id: string;
	readonly error: string;
	readonly attempts: number;
	readonly waiting: number | bigint | string;
	readonly parked_at: Date | string;
}

/** One aggregate, as a key: types and ids are text, and may hold anything. */
const aggregateKey = (aggregateType: string, aggregateId: string) =>
	JSON.stringify([aggregateType, aggregateId]);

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
	const client = yield* SqlClient;
	// The store's policy, read once, for what a parked aggregate's log names.
	const storeIds = aggregateIdFormatterOf(client);
	const sql = client.withoutTransforms();

	// Held to the preset in force when it is built, for every run.
	const privacy =
		config.privacy ??
		(yield* consumerUnderPrivacy({
			place: config.name,
			kind: "subscription",
			sources: config.filter?.aggregateTypes?.map((aggregateType) => ({
				aggregateType,
			})),
			aggregateIds: storeIds,
		}));

	const reader = yield* makePgEventStoreReader(
		config.eventsTable ?? DEFAULT_EVENTS_TABLE,
	);

	const checkpoints = yield* makePgCheckpoints(
		config.checkpointsTable ?? DEFAULT_CHECKPOINTS_TABLE,
	);

	const deadLetters = sql(
		config.deadLettersTable ?? DEFAULT_DEAD_LETTERS_TABLE,
	);

	const parkedTable =
		config.parkedAggregatesTable ?? DEFAULT_PARKED_AGGREGATES_TABLE;

	const parkedAggregates = sql(parkedTable);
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

	// Every batch asks it what to step over: without it, every batch would
	// fail. Asked before anything is written, so a refusal leaves no trace.
	yield* requireParkedAggregates(sql, parkedTable, `Subscription ${name}`);

	yield* checkpoints.ensure(
		name,
		config.startFrom === "end" ? yield* reader.horizon : startPosition,
	);
	yield* checkpoints.recordFilter(name, config.filter);

	/** The aggregates parked here: a batch steps over their events. */
	const parkedKeys = sql<{
		readonly aggregate_type: string;
		readonly aggregate_id: string;
	}>`
		SELECT aggregate_type, aggregate_id FROM ${parkedAggregates} WHERE subscription = ${name}
	`.pipe(
		Effect.mapError(
			toDataError(`Failed to read the aggregates ${name} parked`),
		),
		Effect.map(
			(rows) =>
				new Set(
					rows.map((row) => aggregateKey(row.aggregate_type, row.aggregate_id)),
				),
		),
	);

	/**
	 * The checkpoint's row, for what reports on it. Never the start of the log
	 * in its place: measured from there, a retired version would look as far
	 * behind as the log is long.
	 */
	const checkpoint: Effect.Effect<
		CheckpointState,
		DataError | SubscriptionRemoved
	> = Effect.flatMap(checkpoints.inspect(name), (state) =>
		state === undefined
			? Effect.fail(subscriptionRemoved(name))
			: Effect.succeed(state),
	);

	/** The last event a handler was given, so a failure can be pinned on it. */
	let attempted: PgStoredEvent | undefined;

	const handleWith =
		(handler: (event: PgStoredEvent) => Effect.Effect<unknown, E, R>) =>
		(event: PgStoredEvent): Effect.Effect<void, SubscriptionError<E>, R> =>
			Effect.suspend(() => {
				attempted = event;

				return handler(event) as Effect.Effect<unknown, E | SqlError, R>;
			}).pipe(
				Effect.catchIf(isSqlError, (error) =>
					Effect.fail(
						toDataError(
							`Subscription ${name} failed on event ${event.eventId}`,
						)(error),
					),
				),
				Effect.asVoid,
			) as Effect.Effect<void, SubscriptionError<E>, R>;

	const handle = handleWith(config.handle);

	const handleLate = (
		late: ReadonlyArray<PgStoredEvent>,
		upTo: EventPosition,
	): Effect.Effect<void, SubscriptionError<E>, R> =>
		config.late === undefined || late.length === 0
			? Effect.void
			: (Effect.suspend(
					() =>
						config.late!(late, upTo) as Effect.Effect<unknown, E | SqlError, R>,
				).pipe(
					Effect.catchIf(isSqlError, (error) =>
						Effect.fail(
							toDataError(
								`Subscription ${name} failed after handling events out of their place`,
							)(error),
						),
					),
					Effect.asVoid,
				) as Effect.Effect<void, SubscriptionError<E>, R>);

	/**
	 * The handler for a batch. When readying it fails, the batch's first event
	 * is the one a failure is pinned on: isolated to one event, it is that one.
	 */
	const prepareBatch = (
		events: ReadonlyArray<PgStoredEvent>,
	): Effect.Effect<
		(event: PgStoredEvent) => Effect.Effect<void, SubscriptionError<E>, R>,
		SubscriptionError<E>,
		R
	> => {
		const prepare = config.prepare;

		if (prepare === undefined || events.length === 0) {
			return Effect.succeed(handle);
		}

		return Effect.suspend(() => {
			attempted = events[0];

			return prepare(events) as Effect.Effect<
				(event: PgStoredEvent) => Effect.Effect<unknown, E, R>,
				E | SqlError,
				R
			>;
		}).pipe(
			Effect.catchIf(isSqlError, (error) =>
				Effect.fail(
					toDataError(`Subscription ${name} failed on a batch`)(error),
				),
			),
			Effect.map(handleWith),
		) as Effect.Effect<
			(event: PgStoredEvent) => Effect.Effect<void, SubscriptionError<E>, R>,
			SubscriptionError<E>,
			R
		>;
	};

	/**
	 * Inside a caller's transaction a batch commits only as a savepoint, and
	 * the transaction may still roll it back: what it handled is the caller's
	 * to count once it commits, as `goLive` does.
	 */
	const countCommitted = (handled: number): Effect.Effect<void> =>
		Effect.flatMap(Effect.serviceOption(sql.transactionService), (outer) =>
			Option.isSome(outer)
				? Effect.void
				: count(Metrics.eventsHandled, ...metric, handled),
		);

	/**
	 * A step, plus how far the log was known to be final when it ran, and
	 * whether more may become final without a notification saying so.
	 */
	const advance = (
		batchSize: number,
		target?: EventPosition,
	): Effect.Effect<
		readonly [StepOutcome, EventPosition | undefined, boolean],
		SubscriptionError<E> | SubscriptionRemoved,
		R
	> =>
		Effect.gen(function* () {
			// Look before locking: an idle poll then costs two reads and no
			// transaction id. The look ignores the filter on purpose — rows the
			// filter rejects still have to be stepped over.
			const current = yield* checkpoints.inspect(name);

			// Made with the subscription, so it can only have been taken away.
			if (current === undefined) {
				return yield* Effect.fail(subscriptionRemoved(name));
			}

			const position = current.position;

			if (current.paused) {
				// It moves nothing while paused, but it may have nothing to move
				// for, and then a catch-up is already where it was going. Nothing
				// is stepped over here, so only the events its filter takes count,
				// and of those only the ones a batch would not step over: the
				// events of a parked aggregate wait for `retryParked` anyway.
				if (target === undefined) {
					// An ordinary poll looks at one page only: rereading a whole
					// parked backlog on every poll would never move the checkpoint.
					const pending = yield* reader.readAll(position, {
						limit: batchSize,
						filter: config.filter,
					});

					const setAside =
						pending.events.length === 0 ? new Set<string>() : yield* parkedKeys;

					const owed = pending.events.some(
						(event) =>
							!setAside.has(
								aggregateKey(event.aggregateType, event.aggregateId),
							),
					);

					if (!owed && (pending.events.length === 0 || pending.caughtUp)) {
						return [
							{ status: "paused" },
							pending.next,
							!pending.settled,
						] as const;
					}
				} else {
					// A catch-up to a fixed point pages until the target is
					// covered: later appends cannot move its goal, so only events
					// at or before it count. Anything past it is for a later one.
					let cursor = position;

					let setAside: Set<string> | undefined;

					let heldBack = false;

					let owed = false;

					while (!owed && comparePositions(cursor, target) < 0) {
						const page = yield* reader.readAll(cursor, {
							limit: batchSize,
							filter: config.filter,
						});

						heldBack = !page.settled;

						if (page.events.length > 0) {
							if (setAside === undefined) {
								setAside = yield* parkedKeys;
							}

							const parked = setAside;

							for (const event of page.events) {
								if (comparePositions(positionOf(event), target) > 0) {
									return [{ status: "paused" }, page.next, heldBack] as const;
								}

								if (
									!parked.has(
										aggregateKey(event.aggregateType, event.aggregateId),
									)
								) {
									owed = true;

									break;
								}
							}
						}

						if (!owed && (page.events.length === 0 || page.caughtUp)) {
							return [{ status: "paused" }, page.next, heldBack] as const;
						}

						if (!owed) {
							cursor = page.next;
						}
					}

					if (!owed) {
						return [{ status: "paused" }, cursor, heldBack] as const;
					}
				}

				// A shut gate owes nothing either: the transaction asks it first.
				if (config.gate === undefined) {
					return [{ status: "paused" }, undefined, false] as const;
				}
			} else {
				// The probe asks what the batch would read: without the
				// filter, no live event ahead reads as nothing ahead, and an
				// opted-in archived backlog is skipped as idle.
				const ahead = yield* reader.readAll(position, {
					limit: 1,
					filter:
						config.filter?.includeArchived === true
							? { includeArchived: true as const }
							: undefined,
				});

				if (ahead.events.length === 0) {
					// Through, with nothing to move: what failed before is over.
					if (current.failures > 0) {
						yield* checkpoints.clearFailures(name);
					}

					return [{ status: "idle" }, ahead.next, !ahead.settled] as const;
				}
			}

			const result = yield* inTransaction(
				Effect.gen(function* () {
					if (config.gate !== undefined && !(yield* config.gate)) {
						return [{ status: "closed" }, undefined, false] as const;
					}

					const claimed = yield* checkpoints.claim(name);

					// Paused since the look, held by another consumer, or gone.
					if (claimed === undefined) {
						const state = yield* checkpoints.inspect(name);

						if (state === undefined) {
							return yield* Effect.fail(subscriptionRemoved(name));
						}

						return [
							{ status: state.paused ? "paused" : "busy" },
							undefined,
							false,
						] as const;
					}

					const batch = yield* reader.readAll(claimed, {
						limit: batchSize,
						filter: config.filter,
					});

					const setAside =
						batch.events.length === 0 ? new Set<string>() : yield* parkedKeys;

					const owed = batch.events.filter(
						(event) =>
							!setAside.has(
								aggregateKey(event.aggregateType, event.aggregateId),
							),
					);

					const handleOwed = yield* prepareBatch(owed);

					for (const event of owed) {
						yield* handleOwed(event);
					}

					const handled = owed.length;

					if (comparePositions(batch.next, claimed) > 0) {
						yield* checkpoints.write(name, batch.next);
					}

					return [
						{
							status: "processed",
							events: handled,
							caughtUp: batch.caughtUp,
						},
						batch.caughtUp ? batch.next : undefined,
						false,
					] as const;
				}),
			);

			// For `status`: a shut gate is not falling behind.
			if (result[0].status === "closed" && !current.closed) {
				yield* checkpoints.markClosed(name);
			}

			return result;
		}).pipe(
			Effect.tap(([outcome]) =>
				Effect.andThen(
					Effect.annotateCurrentSpan({
						[SpanAttributes.outcome]: outcome.status,
						[SpanAttributes.eventCount]:
							outcome.status === "processed" ? outcome.events : 0,
					}),
					outcome.status === "processed"
						? countCommitted(outcome.events)
						: Effect.void,
				),
			),
			// A checkpoint that is gone is no batch that failed, nor is one a
			// projection version going live turned away: `run` waits that out.
			Effect.tapCause((cause) =>
				Cause.hasInterruptsOnly(cause) ||
				Option.exists(
					Cause.findErrorOption(cause),
					(error) =>
						isSubscriptionRemoved(error) || isProjectionVersionBusy(error),
				)
					? Effect.void
					: count(Metrics.batchesFailed, ...metric),
			),
			Effect.withSpan(Spans.step, {
				attributes: { [SpanAttributes.subscription]: name },
			}),
		);

	const step = (
		batchSize = defaultBatchSize,
	): Effect.Effect<
		StepOutcome,
		SubscriptionError<E> | SubscriptionRemoved,
		R
	> => Effect.map(advance(batchSize), ([outcome]) => outcome);

	const catchUpTo = (
		target: EventPosition,
	): Effect.Effect<
		number,
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	> =>
		Effect.gen(function* () {
			let handled = 0;

			while (true) {
				const [outcome, final, heldBack] = yield* advance(
					defaultBatchSize,
					target,
				);

				if (outcome.status === "processed") handled += outcome.events;

				if (outcome.status === "closed") return handled;

				if (final !== undefined && comparePositions(final, target) >= 0) {
					return handled;
				}

				if (outcome.status === "paused" && !heldBack) {
					return yield* Effect.fail(subscriptionPaused(name));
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
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	> = Effect.flatMap(reader.tip, catchUpTo);

	const drain: Effect.Effect<
		number,
		SubscriptionError<E> | SubscriptionRemoved,
		R
	> = Effect.gen(function* () {
		let handled = 0;

		while (true) {
			const outcome = yield* step();

			if (outcome.status === "busy") {
				yield* Effect.sleep("10 millis");
				continue;
			}

			if (outcome.status !== "processed") return handled;

			handled += outcome.events;

			if (outcome.caughtUp) return handled;
		}
	});

	/**
	 * Records the event as a dead letter, or parks its aggregate, and steps
	 * past it — but only if it is still the next one, since another consumer
	 * may have handled it meanwhile.
	 */
	const park = Effect.fnUntraced(function* (
		event: PgStoredEvent,
		error: string,
		attempts: number,
		what: "event" | "aggregate",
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

				if (what === "aggregate") {
					yield* sql`
						INSERT INTO ${parkedAggregates} (subscription, aggregate_type, aggregate_id, version, event_id, error, attempts)
						VALUES (${name}, ${event.aggregateType}, ${event.aggregateId}, ${event.version}, ${event.eventId}::text::uuid, ${error}, ${attempts})
						ON CONFLICT DO NOTHING
					`;
					yield* checkpoints.write(name, positionOf(event));

					return true;
				}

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

	/** How far behind `position` the log is; sets the gauge. */
	const lagFrom = (position: EventPosition): Effect.Effect<Lag, DataError> =>
		Effect.gen(function* () {
			const measured = yield* reader.lag(position, config.filter);

			yield* setSeconds(Metrics.lag, measured.behind, metric);

			return measured;
		}).pipe(
			Effect.withSpan("Subscription.lag", {
				attributes: { [SpanAttributes.subscription]: name },
			}),
		);

	/** A shut gate's lag: something else feeds what it would. */
	const noLag = setSeconds(Metrics.lag, Duration.zero, metric);

	const lag: Effect.Effect<Lag, DataError | SubscriptionRemoved> =
		Effect.flatMap(checkpoint, (state) =>
			state.closed
				? Effect.as(noLag, { behind: Duration.zero, settled: true })
				: lagFrom(state.position),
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
			/** Since when every sample found this subscription behind with its next event held back. */
			let unsettledSince: number | undefined;
			let warnedAt: number | undefined;
			let failures = 0;
			/** Events still to take one at a time, to find the one that fails. */
			let isolating = 0;
			/** Consecutive looks that found events held back by an open transaction. */
			let pending = 0;
			/** Whether the gate was shut at the last look: then there is no lag to speak of. */
			let closed = false;
			/** Whether it was paused at the last look: then it is behind on purpose. */
			let paused = false;
			/** Whether its checkpoint was gone at the last look: then it waits. */
			let removed = false;

			// Held to the preset it was built under before anything is
			// delivered, and asked again before each batch and each failure it
			// reports: a source it reads by name alone may since declare more.
			let { failureText, aggregateIds: formatId } =
				yield* privacy.resolve(options);

			const refresh = Effect.map(privacy.resolve(options), (now) => {
				failureText = now.failureText;
				formatId = now.aggregateIds;
			});

			const describeAggregate = (
				aggregateType: string,
				aggregateId: string,
			): string => {
				const formatted = formatId.format(aggregateId);

				return formatted === undefined
					? aggregateType
					: `${aggregateType} ${formatted}`;
			};

			const logDebugFailure = (message: string, cause: Cause.Cause<unknown>) =>
				failureText === "full"
					? Effect.logDebug(message, cause)
					: Effect.logDebug(`${message}: ${formatFailure(cause, failureText)}`);

			const logWarnFailure = (message: string, cause: Cause.Cause<unknown>) =>
				failureText === "full"
					? Effect.logWarning(message, cause)
					: Effect.logWarning(
							`${message}: ${formatFailure(cause, failureText)}`,
						);

			/**
			 * Measures the lag, and what holds the log back. Once this
			 * subscription has been behind, with its next unhandled event held
			 * back by an open transaction, for `warnAfter`, a warning names what
			 * it waits for — again every `warnAfter` for as long as that lasts.
			 */
			const sample = Effect.gen(function* () {
				const state = yield* checkpoints.inspect(name);

				// Gone since the last look: measured from the start of the log,
				// the lag would be the whole of it.
				if (state === undefined) return;

				// Shut since a consumer last looked, as a version gone live
				// inline is: its checkpoint stopped where the bus took over.
				if (state.closed) return yield* noLag;

				const { lag: measured, blocker } = yield* reader
					.sampleLag(state.position, config.filter)
					.pipe(
						Effect.tap(({ lag: observed }) =>
							setSeconds(Metrics.lag, observed.behind, metric),
						),
						Effect.withSpan("Subscription.lag", {
							attributes: { [SpanAttributes.subscription]: name },
						}),
					);

				const now = yield* Clock.currentTimeMillis;

				if (paused || measured.settled || Duration.isZero(measured.behind)) {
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
						: logDebugFailure(
								`Subscription ${name} could not measure its lag`,
								cause,
							),
				),
			);

			while (true) {
				const now = yield* Clock.currentTimeMillis;

				if (!closed && !removed && now - sampledAt >= sampleEvery) {
					sampledAt = now;
					yield* sample;
				}

				yield* refresh;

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

				// Nothing to retry, or to park: it waits for the checkpoint to be
				// made again, by a reset, say, looking no more often than it polls.
				if (
					outcome.status === "failed" &&
					Option.exists(
						Cause.findErrorOption(outcome.cause),
						isSubscriptionRemoved,
					)
				) {
					if (!removed) {
						removed = true;
						yield* Effect.logWarning(
							`Subscription ${name} has no checkpoint: it was retired or removed, and handles nothing until the checkpoint is made again`,
						);
					}

					yield* Effect.sleep(pollInterval);
					continue;
				}

				// Back, whatever the batch then did: failing, it is still owed a
				// measure of its lag.
				if (removed) {
					removed = false;
					yield* Effect.logInfo(
						`Subscription ${name} has its checkpoint again`,
					);
				}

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
					// The batch may have met a source built while it ran.
					yield* refresh;

					const culprit = attempted;
					const single = size === 1;

					isolating = Math.max(isolating, defaultBatchSize);

					if (options.onFailure !== undefined) {
						yield* options
							.onFailure(outcome.cause, culprit)
							.pipe(
								Effect.catchCause((cause) =>
									Cause.hasInterruptsOnly(cause)
										? Effect.failCause(cause as Cause.Cause<never>)
										: Effect.void,
								),
							);
					}

					const errorText = formatFailure(outcome.cause, failureText);

					yield* failureText === "full"
						? Effect.logWarning(
								`Subscription ${name} failed (attempt ${failures})`,
								outcome.cause,
							)
						: Effect.logWarning(
								`Subscription ${name} failed (attempt ${failures}): ${errorText}`,
							);
					// For `status`, on every instance: the attempts counted
					// there are the subscription's, whoever made them.
					yield* checkpoints
						.recordFailure(name, errorText)
						.pipe(
							Effect.catchCause((cause) =>
								Cause.hasInterruptsOnly(cause)
									? Effect.failCause(cause as Cause.Cause<never>)
									: logDebugFailure(
											`Subscription ${name} could not record its failure`,
											cause,
										),
							),
						);

					if (
						single &&
						culprit !== undefined &&
						options.deadLetterAfter !== undefined &&
						failures >= options.deadLetterAfter
					) {
						const parks = options.park ?? "event";

						const parked = yield* park(
							culprit,
							errorText,
							failures,
							parks,
						).pipe(
							Effect.catchCause((cause) =>
								Cause.hasInterruptsOnly(cause)
									? Effect.failCause(cause as Cause.Cause<never>)
									: Effect.as(
											logWarnFailure(
												`Subscription ${name} could not park ${parks === "event" ? `event ${culprit.eventId}` : `aggregate ${describeAggregate(culprit.aggregateType, culprit.aggregateId)}`}`,
												cause,
											),
											false,
										),
							),
						);

						if (parked) {
							yield* count(
								parks === "event"
									? Metrics.deadLetters
									: Metrics.parkedAggregates,
								...metric,
							);
							yield* Effect.logError(
								parks === "event"
									? `Subscription ${name} parked event ${culprit.eventId} after ${failures} attempts`
									: `Subscription ${name} parked aggregate ${describeAggregate(culprit.aggregateType, culprit.aggregateId)} at version ${culprit.version}, event ${culprit.eventId}, after ${failures} attempts: its events wait for retryParked`,
							);
							failures = 0;
							continue;
						}
					}

					yield* Effect.sleep(yield* retryDelay(retrySchedule, failures));
					continue;
				}

				failures = 0;

				// It owes nothing from here on, and samples no more: what was
				// measured before would stand on the gauge for good.
				if (outcome.status === "closed" && !closed) yield* noLag;

				closed = outcome.status === "closed";

				if ((outcome.status === "paused") !== paused) {
					paused = outcome.status === "paused";
					yield* Effect.logDebug(
						`Subscription ${name} is ${paused ? "paused" : "resumed"}`,
					);
				}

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
				yield* sql`DELETE FROM ${parkedAggregates} WHERE subscription = ${name}`;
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
	): Effect.Effect<
		boolean,
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	> =>
		inTransaction(
			Effect.gen(function* () {
				// The checkpoint's lock first, as a batch and `park` take it: a
				// pause then either waits for this or is seen by it.
				const position = yield* checkpoints.claimWaiting(name);

				// Its read model is no longer kept: nothing goes into it.
				if (position === undefined) {
					return yield* Effect.fail(subscriptionRemoved(name));
				}

				if ((yield* checkpoints.inspect(name))?.paused) {
					return yield* Effect.fail(subscriptionPaused(name));
				}

				const parked = yield* sql<ParkedRow>`
					SELECT e.aggregate_type, e.aggregate_id, e.version, e.archived
					FROM ${deadLetters} d JOIN ${events} e ON e.event_id = d.event_id
					WHERE d.subscription = ${name} AND d.event_id = ${eventId}::text::uuid
					FOR UPDATE OF d SKIP LOCKED
				`;

				const row = parked[0];

				if (!row) return false;

				// A retry takes the subscription's archive policy: with the
				// default filter an archived entry stays parked, for an
				// opted-in retry to handle.
				if (row.archived && config.filter?.includeArchived !== true) {
					return false;
				}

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
				yield* handleLate([event], position);
				yield* sql`DELETE FROM ${deadLetters} WHERE subscription = ${name} AND event_id = ${eventId}::text::uuid`;

				return true;
			}),
		);

	const eventTypes = config.filter?.eventTypes;

	/** Only the event types the filter takes; the rest are the aggregate's own. */
	const takesType = eventTypes
		? sql`AND ${sql.in("event_type", eventTypes)}`
		: sql.literal("");

	/** With the default filter the waiting count owes archived events nothing. */
	const takesArchived =
		config.filter?.includeArchived === true
			? sql.literal("")
			: sql`AND archived = false`;

	const listParked: Effect.Effect<
		ReadonlyArray<ParkedAggregate>,
		DataError | SubscriptionRemoved
	> = Effect.gen(function* () {
		// What waits is counted up to it: from the start, nothing would.
		const { position } = yield* checkpoint;

		const rows = yield* sql<ParkedAggregateRow>`
			SELECT p.subscription, p.aggregate_type, p.aggregate_id, p.version,
				p.event_id::text AS event_id, p.error, p.attempts, p.parked_at,
				(
					SELECT count(*) FROM ${events}
					WHERE aggregate_type = p.aggregate_type AND aggregate_id = p.aggregate_id
						AND version >= p.version
						AND (transaction_id, global_seq) <= (${position.transactionId.toString()}::text::xid8, ${position.globalSeq}::bigint)
						${takesType}
						${takesArchived}
				) AS waiting
			FROM ${parkedAggregates} p WHERE p.subscription = ${name}
			ORDER BY p.parked_at, p.aggregate_type, p.aggregate_id
		`.pipe(
			Effect.mapError(
				toDataError(`Failed to read the aggregates ${name} parked`),
			),
		);

		return rows.map((row): ParkedAggregate => ({
			subscription: row.subscription,
			aggregateType: row.aggregate_type,
			aggregateId: row.aggregate_id,
			version: row.version,
			eventId: row.event_id,
			error: row.error,
			attempts: row.attempts,
			waiting: Number(row.waiting),
			parkedAt: new Date(row.parked_at),
		}));
	});

	const retryParked = (
		aggregateType: string,
		aggregateId: string,
	): Effect.Effect<
		boolean,
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	> =>
		inTransaction(
			Effect.gen(function* () {
				// The checkpoint's lock, as a batch takes it: no batch moves the
				// checkpoint meanwhile, so what waits is everything up to it.
				const position = yield* checkpoints.claimWaiting(name);

				// Without one, nothing would be found waiting, and the events
				// would be lost with the parked row.
				if (position === undefined) {
					return yield* Effect.fail(subscriptionRemoved(name));
				}

				if ((yield* checkpoints.inspect(name))?.paused) {
					return yield* Effect.fail(subscriptionPaused(name));
				}

				const parked = yield* sql<{ readonly version: number }>`
					SELECT version FROM ${parkedAggregates}
					WHERE subscription = ${name} AND aggregate_type = ${aggregateType} AND aggregate_id = ${aggregateId}
					FOR UPDATE
				`;

				const row = parked[0];

				if (!row) return false;

				// This aggregate's waiting versions that are archived: a retry
				// takes the subscription's archive policy, so with the default
				// filter they are stepped over, for an opted-in retry.
				const archived = yield* sql<{ readonly version: number }>`
					SELECT version FROM ${events}
					WHERE aggregate_type = ${aggregateType} AND aggregate_id = ${aggregateId}
						AND version >= ${row.version}
						AND archived = true
						AND (transaction_id, global_seq) <= (${position.transactionId.toString()}::text::xid8, ${position.globalSeq}::bigint)
				`;

				const skipped = new Set(archived.map((entry) => Number(entry.version)));

				const stream = yield* reader.readStream(
					aggregateType,
					aggregateId,
					row.version - 1,
				);

				const owed: Array<PgStoredEvent> = [];
				let skippedArchived = false;

				for (const event of stream) {
					if (comparePositions(positionOf(event), position) > 0) break;

					if (eventTypes && !eventTypes.includes(event.eventType)) continue;

					if (
						config.filter?.includeArchived !== true &&
						skipped.has(event.version)
					) {
						skippedArchived = true;

						continue;
					}

					owed.push(event);
				}

				// Readied together, as a batch is: a projector decodes what
				// waits with one `decodeMany`.
				const handleOwed = yield* prepareBatch(owed);

				for (const event of owed) {
					yield* handleOwed(event);
				}

				yield* handleLate(owed, position);

				// Nothing owed under this filter, but everything waiting is
				// archived: stay parked, for an opted-in retry to handle.
				if (owed.length === 0 && skippedArchived) {
					return false;
				}

				yield* sql`
					DELETE FROM ${parkedAggregates}
					WHERE subscription = ${name} AND aggregate_type = ${aggregateType} AND aggregate_id = ${aggregateId}
				`;

				return true;
			}),
		);

	/** Never on a checkpoint that is gone: that would bring it back at the start. */
	const setPaused = (
		paused: boolean,
	): Effect.Effect<void, DataError | SubscriptionRemoved> =>
		Effect.flatMap(checkpoints.setPaused(name, paused), (found) =>
			found ? Effect.void : Effect.fail(subscriptionRemoved(name)),
		);

	const status: Effect.Effect<
		SubscriptionStatus,
		DataError | SubscriptionRemoved
	> = Effect.gen(function* () {
		const state = yield* checkpoint;
		const letters = yield* countBySubscription(sql, deadLetters, name);
		const aggregates = yield* countBySubscription(sql, parkedAggregates, name);

		return toStatus(
			state,
			state.closed ? 0 : yield* reader.backlog(state.position, config.filter),
			letters.get(name) ?? 0,
			aggregates.get(name) ?? 0,
		);
	}).pipe(
		Effect.withSpan("Subscription.status", {
			attributes: { [SpanAttributes.subscription]: name },
		}),
	);

	return bindConsumerPrivacy(
		{
			name,
			step,
			drain,
			catchUp,
			catchUpTo,
			pause: setPaused(true),
			resume: setPaused(false),
			isPaused: Effect.map(checkpoint, (state) => state.paused),
			status,
			run,
			reset,
			position: Effect.map(checkpoint, (state) => state.position),
			lag,
			deadLetters: listDeadLetters,
			retryDeadLetter,
			parked: listParked,
			retryParked,
		},
		privacy,
	);
});

const toStatus = (
	state: CheckpointState,
	behind: number,
	deadLetters: number,
	parkedAggregates: number,
): SubscriptionStatus => ({
	name: state.name,
	position: state.position,
	paused: state.paused,
	closed: state.closed,
	behind,
	failures: state.failures,
	lastError: state.lastError,
	deadLetters,
	parkedAggregates,
	updatedAt: state.updatedAt,
});

/** Rows per subscription, of dead letters or parked aggregates: one's, or every one's. */
const countBySubscription = (
	sql: SqlClient,
	table: ReturnType<SqlClient>,
	name?: string,
): Effect.Effect<ReadonlyMap<string, number>, DataError> =>
	sql<{ readonly subscription: string; readonly parked: number | string }>`
		SELECT subscription, count(*) AS parked FROM ${table}
		${name === undefined ? sql.literal("") : sql`WHERE subscription = ${name}`}
		GROUP BY subscription
	`.pipe(
		Effect.mapError(toDataError("Failed to count what subscriptions parked")),
		Effect.map(
			(rows) =>
				new Map(rows.map((row) => [row.subscription, Number(row.parked)])),
		),
	);

export interface ListPgSubscriptionsOptions {
	readonly eventsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
	readonly deadLettersTable?: string | undefined;
	readonly parkedAggregatesTable?: string | undefined;
}

/**
 * The status of every checkpoint in the table, each partition's on its own,
 * from any instance, without knowing the subscriptions: each keeps its filter
 * with its checkpoint. One not made since 0.3.0 has said nothing of its
 * filter yet, so until it is, `behind` counts every event past its position.
 * It lists the rows there are, so a subscription retired or removed is simply
 * not among them.
 */
export const listPgSubscriptions = Effect.fn("listPgSubscriptions")(function* (
	options: ListPgSubscriptionsOptions = {},
): Effect.fn.Return<ReadonlyArray<SubscriptionStatus>, DataError, SqlClient> {
	const sql = (yield* SqlClient).withoutTransforms();
	const reader = yield* makePgEventStoreReader(options.eventsTable);

	const checkpoints = yield* makePgCheckpoints(
		options.checkpointsTable ?? DEFAULT_CHECKPOINTS_TABLE,
	);

	const parkedTable =
		options.parkedAggregatesTable ?? DEFAULT_PARKED_AGGREGATES_TABLE;

	yield* requireParkedAggregates(sql, parkedTable, "Listing subscriptions");

	const states = yield* checkpoints.list;

	const letters = yield* countBySubscription(
		sql,
		sql(options.deadLettersTable ?? DEFAULT_DEAD_LETTERS_TABLE),
	);

	const aggregates = yield* countBySubscription(sql, sql(parkedTable));

	return yield* Effect.forEach(states, (state) =>
		Effect.map(
			state.closed
				? Effect.succeed(0)
				: reader.backlog(state.position, state.filter),
			(behind) =>
				toStatus(
					state,
					behind,
					letters.get(state.name) ?? 0,
					aggregates.get(state.name) ?? 0,
				),
		),
	);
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

			// A setting the preset refuses fails the layer, not the fiber.
			yield* checkConsumerPrivacy(subscription, options);
			yield* Effect.forkScoped(subscription.run(options));
		}),
	);
