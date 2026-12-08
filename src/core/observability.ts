import { Duration, Effect, Metric } from "effect";

/**
 * Every span a store records, by the same name on every store. An exporter
 * is the application's to provide: with none, these cost next to nothing.
 */
export const Spans = {
	/** A dispatch, with every command it cascades into. `command`. */
	dispatch: "CommandBus.dispatch",
	/** Committing a dispatch's batch of statements, on an asynchronous SQLite. `statement.count`. */
	commit: "CommandBus.commit",
	/** One event handler of a dispatch. `event.type`. */
	handle: "EventHandler.handle",
	/** `aggregate.type`, `aggregate.id`. */
	load: "Repository.load",
	/** `aggregate.type`, `aggregate.id`, `aggregate.version` (the expected one), `event.count`. */
	append: "Repository.append",
	/** A read of the log in order. `event.count`. */
	readAll: "EventStoreReader.readAll",
	readStream: "EventStoreReader.readStream",
	/**
	 * A projection applied in the dispatch that wrote its events: per event on
	 * Postgres (`projection`, `event.type`), per catch-up on SQLite
	 * (`projection`, `event.count`).
	 */
	project: "Projection.apply",
	/**
	 * One batch of a consumer behind a checkpoint: a subscription, projector
	 * or process manager. `subscription`, `event.count`, `outcome`.
	 */
	step: "Subscription.step",
	/** A queued message handed to its consumer. `queue`, `message.id`, `message.attempts`. */
	deliver: "Outbox.deliver",
} as const;

/** The span attributes, by the same key on every store. */
export const SpanAttributes = {
	command: "command",
	aggregateType: "aggregate.type",
	aggregateId: "aggregate.id",
	aggregateVersion: "aggregate.version",
	eventCount: "event.count",
	eventType: "event.type",
	statementCount: "statement.count",
	projection: "projection",
	subscription: "subscription",
	outcome: "outcome",
	queue: "queue",
	messageId: "message.id",
	messageAttempts: "message.attempts",
} as const;

/** What metrics are split by: one of these each, never more. */
export const MetricAttributes = {
	aggregateType: "aggregate_type",
	command: "command",
	subscription: "subscription",
	queue: "queue",
} as const;

/**
 * Every metric a store records, through Effect's `Metric`, so whatever
 * exporter the application installs reads them. The attribute each one is
 * split by is in its description.
 */
export const Metrics = {
	eventsAppended: Metric.counter("framework_events_appended", {
		description:
			"Events committed by a bus, by aggregate_type. Counted once the dispatch commits; a dispatch that joins a caller's transaction is not counted.",
		incremental: true,
	}),
	dispatchConflicts: Metric.counter("framework_dispatch_conflicts", {
		description:
			"Dispatch attempts that lost a race for an aggregate's next version, by command.",
		incremental: true,
	}),
	dispatchRetries: Metric.counter("framework_dispatch_retries", {
		description: "Dispatches run again after a conflict, by command.",
		incremental: true,
	}),
	eventsHandled: Metric.counter("framework_subscription_events_handled", {
		description:
			"Events a consumer behind a checkpoint handled and committed, by subscription.",
		incremental: true,
	}),
	batchesFailed: Metric.counter("framework_subscription_batches_failed", {
		description:
			"Batches of a consumer behind a checkpoint that failed, by subscription. Nothing a failed batch did is kept.",
		incremental: true,
	}),
	deadLetters: Metric.counter("framework_subscription_dead_letters", {
		description:
			"Events a subscription gave up on and parked, by subscription.",
		incremental: true,
	}),
	parkedAggregates: Metric.counter("framework_subscription_parked_aggregates", {
		description:
			"Aggregates a subscription parked after one of their events kept failing, by subscription.",
		incremental: true,
	}),
	lag: Metric.gauge("framework_subscription_lag_seconds", {
		description:
			"Age of the oldest committed event a subscription has not handled yet, by subscription; 0 when it has handled everything.",
	}),
	horizonAge: Metric.gauge("framework_horizon_age_seconds", {
		description:
			"How long the oldest open transaction that has written has been open, which every consumer of the log waits behind; 0 when none is.",
	}),
	queueDepth: Metric.gauge("framework_queue_depth", {
		description:
			"Messages of a queue not done yet, waiting or being delivered, by queue.",
	}),
} as const;

/** Adds `amount` to a metric, split by one attribute. */
export const count = (
	metric: Metric.Metric<number, unknown>,
	attribute: string,
	value: string,
	amount = 1,
): Effect.Effect<void> =>
	amount === 0
		? Effect.void
		: Metric.update(
				Metric.withAttributes(metric, { [attribute]: value }),
				amount,
			);

/** Sets a gauge in seconds, split by one attribute, or by none. */
export const setSeconds = (
	gauge: Metric.Metric<number, unknown>,
	duration: Duration.Duration,
	attribute?: readonly [string, string],
): Effect.Effect<void> =>
	Metric.update(
		attribute
			? Metric.withAttributes(gauge, { [attribute[0]]: attribute[1] })
			: gauge,
		Duration.toMillis(duration) / 1000,
	);

/** Adds `amount` events of one aggregate type to a dispatch's tally. */
export const tally = (
	appended: Map<string, number>,
	aggregateType: string,
	amount: number,
): void => {
	appended.set(aggregateType, (appended.get(aggregateType) ?? 0) + amount);
};

/** Counts what a dispatch committed, from its tally. */
export const countAppended = (
	appended: ReadonlyMap<string, number>,
): Effect.Effect<void> =>
	Effect.forEach(
		appended,
		([aggregateType, events]) =>
			count(
				Metrics.eventsAppended,
				MetricAttributes.aggregateType,
				aggregateType,
				events,
			),
		{ discard: true },
	);
