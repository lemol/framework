import {
	type DataError,
	type FailureText,
	MetricAttributes,
	Metrics,
	SpanAttributes,
	Spans,
	storageError,
} from "@lemol/framework/core";
import { withSchemaSessionLock } from "@lemol/framework/eventstore-pg";
import {
	Cause,
	Context,
	Duration,
	Effect,
	Layer,
	Metric,
	Option,
	type Schedule,
	Schema,
} from "effect";
import * as PersistedQueue from "effect/persistence/PersistedQueue";
import { SqlClient } from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";
import {
	PgQueueFailureBoundary,
	deadLetterFromCause,
	deliveryFailureFromCause,
	isPgQueueStore,
	isolateHook,
	makeDeliveryFailure,
	makePgQueueStore,
	safeFormatFailure,
} from "./queue-store";
import {
	DEFAULT_QUEUE_TABLE,
	PgScheduledQueue,
	installPgScheduledQueue,
	layerPgScheduledCleanup,
	layerPgScheduledQueue,
} from "./scheduled";

export interface PgQueueStoreOptions {
	/**
	 * The queue table, as a plain name: the store derives index names from it
	 * and cannot take a schema-qualified one. Choose the schema with the
	 * connection's `search_path`.
	 */
	readonly tableName?: string | undefined;
	/** How often an idle worker looks for messages another process enqueued. */
	readonly pollInterval?: Duration.Input | undefined;
	readonly lockRefreshInterval?: Duration.Input | undefined;
	/** How long a message stays claimed after its worker stops refreshing it. */
	readonly lockExpiration?: Duration.Input | undefined;
}

/** Counts what a queue holds, for the `framework_queue_depth` gauge. */
export interface PgQueueDepth {
	/** Messages of the queue not done yet, delivered or not. */
	readonly depth: (queue: string) => Effect.Effect<number, SqlError>;
}

export const PgQueueDepth = Context.Service<PgQueueDepth>(
	"@lemol/framework/distributed-pg/PgQueueDepth",
);

const layerPgQueueDepth = (
	options?: PgQueueStoreOptions,
): Layer.Layer<PgQueueDepth, never, SqlClient> =>
	Layer.effect(
		PgQueueDepth,
		Effect.map(SqlClient, (client) => {
			const sql = client.withoutTransforms();
			const table = sql(options?.tableName ?? DEFAULT_QUEUE_TABLE);

			return {
				depth: (queue) =>
					sql<{ readonly waiting: string }>`
						SELECT count(*)::text AS waiting FROM ${table}
						WHERE queue_name = ${queue} AND state = 'pending'
					`.pipe(Effect.map((rows) => Number(rows[0]?.waiting ?? 0))),
			};
		}),
	);

export interface PgQueueCleanupOptions {
	/**
	 * How long a completed message — or a moved or cancelled scheduled
	 * message — is kept, measured from when it completed, moved or was
	 * cancelled. While it is kept, publishing its id again is dropped.
	 *
	 * Once pruned, publishing its id again re-enqueues it: for a completed or
	 * moved command its idempotency key still keeps that a no-op, whereas a
	 * cancelled command never ran and has no idempotency key, so re-issuing its
	 * id after pruning will schedule or run it again. Defaults to 7 days.
	 */
	readonly olderThan?: Duration.Input | undefined;
	/** How often to prune. Defaults to an hour. */
	readonly every?: Duration.Input | undefined;
}

export interface PgQueuesOptions extends PgQueueStoreOptions {
	/**
	 * Prunes completed messages (on Effect's `PersistedQueue.layerCleanup`) and
	 * moved or cancelled scheduled rows (`layerPgScheduledCleanup`) for as long
	 * as the layer lives. Failed messages and pending scheduled rows are kept.
	 * Off unless given; `true` takes the defaults. Safe on every instance at
	 * once.
	 */
	readonly cleanup?: PgQueueCleanupOptions | boolean | undefined;
}

/**
 * Durable queues in the same Postgres database as the events, on Effect's
 * `PersistedQueue`. Sharing the database is the point: a message enqueued in a
 * transaction commits or rolls back with everything else that transaction did.
 *
 * It creates its table on first use, one instance at a time: every node of a
 * deployment builds this layer as it starts.
 */
export const layerPgQueues = (
	options?: PgQueuesOptions,
): Layer.Layer<
	| PersistedQueue.PersistedQueueFactory
	| PersistedQueue.PersistedQueueStore
	| PgQueueDepth
	| PgScheduledQueue,
	SqlError,
	SqlClient
> => {
	// The store stays visible, for `PersistedQueue.layerCleanup` and the schedule relay.
	const queues = PersistedQueue.layer.pipe(
		Layer.provideMerge(
			Layer.effect(
				PersistedQueue.PersistedQueueStore,
				Effect.andThen(installPgQueues(options), makePgQueueStore(options)),
			),
		),
		Layer.merge(layerPgQueueDepth(options)),
		Layer.merge(layerPgScheduledQueue(options)),
	);

	const cleanup = options?.cleanup === true ? {} : options?.cleanup;

	if (cleanup === undefined || cleanup === false) return queues;

	const olderThan = cleanup.olderThan ?? "7 days";
	const every = cleanup.every ?? "1 hour";

	return Layer.provideMerge(
		// No `failedTimeToLive`: dead letters stay.
		Layer.merge(
			PersistedQueue.layerCleanup({
				timeToLive: olderThan,
				interval: every,
			}),
			layerPgScheduledCleanup({ olderThan, every }),
		),
		queues,
	);
};

/**
 * Creates the queue and schedule tables if they are missing, behind the lock
 * the rest of the schema installs under. The store migrates itself, but not
 * safely when two sessions start at once; this runs that migration with the
 * others kept out.
 */
export const installPgQueues = (
	options?: PgQueueStoreOptions,
): Effect.Effect<void, SqlError, SqlClient> =>
	withSchemaSessionLock(
		Effect.andThen(
			Effect.scoped(Effect.asVoid(PersistedQueue.makeStoreSql(options))),
			installPgScheduledQueue(options),
		),
	);

export interface OutboxOptions<A> {
	/** Names the queue; publishers and relays with one name share it. */
	readonly name: string;
	readonly schema: Schema.Codec<A, any>;
	/** Deliveries to attempt before a message is set aside as failed. Defaults to 10. */
	readonly maxAttempts?: number | undefined;
	/** Delay before a failed message is offered again, by attempt. */
	readonly retrySchedule?: Schedule.Schedule<any, number> | undefined;
}

export interface RelayOptions<A = unknown> {
	/** Messages delivered at once by this process. Defaults to 1. */
	readonly concurrency?: number | undefined;
	/**
	 * How often to count the messages waiting, for the
	 * `framework_queue_depth` gauge. Defaults to five seconds.
	 */
	readonly sampleInterval?: Duration.Input | undefined;
	/**
	 * What is kept about a delivery failure in `effect_queue.last_failure` and
	 * the relay's log lines. Defaults to `"full"` (`Cause.pretty`); pass
	 * `"safe"` or a custom formatter to keep personal values out.
	 */
	readonly failureText?: FailureText | undefined;
	/**
	 * Called with the full failure `cause`, the decoded message (or `undefined`
	 * when the stored row could not be decoded) and its delivery info on each
	 * failed attempt, so the application can report it to a sink its own rules
	 * allow while keeping stored and logged text `"safe"`.
	 */
	readonly onFailure?:
		| ((
				cause: Cause.Cause<unknown>,
				message: A | undefined,
				info: MessageInfo,
		  ) => Effect.Effect<unknown, unknown>)
		| undefined;
}

export interface PublishOptions {
	readonly id?: string | undefined;
	/**
	 * When the message becomes due. Until then it waits in the schedule table
	 * and can be withdrawn with `cancel`; once due, a relay moves it into the
	 * queue under the same id.
	 */
	readonly deliverAt?: Date | undefined;
}

export interface MessageInfo {
	readonly id: string;
	/** 1 on the first delivery. */
	readonly attempts: number;
}

/**
 * The transactional outbox: record the intent to tell someone in the same
 * transaction as the change, and let a relay do the telling afterwards.
 */
export interface Outbox<A> {
	readonly name: string;
	/**
	 * Enqueues a message and resolves to its id. Inside a transaction the
	 * message exists only if that transaction commits. A message with an id the
	 * queue has already seen is dropped, so a caller that can derive the id from
	 * its cause may publish as often as it likes.
	 */
	readonly publish: (
		message: A,
		options?: PublishOptions,
	) => Effect.Effect<string, DataError>;
	/**
	 * Withdraws a scheduled message that is not yet due and reports whether it
	 * did.
	 */
	readonly cancel: (id: string) => Effect.Effect<boolean, DataError>;
	/**
	 * Delivers messages until interrupted, across as many processes as run it.
	 * Delivery is at least once: a message counts as delivered when `deliver`
	 * succeeds, and a crash just after that hands it out again, so `deliver`
	 * has to tolerate a repeat.
	 */
	readonly relay: <E, R>(
		deliver: (message: A, info: MessageInfo) => Effect.Effect<unknown, E, R>,
		options?: RelayOptions<A>,
	) => Effect.Effect<never, never, R>;
	/**
	 * Messages not done yet, and sets the `framework_queue_depth` gauge. Needs
	 * the store `layerPgQueues` builds.
	 */
	readonly depth: Effect.Effect<number, DataError>;
}

export const makeOutbox = Effect.fnUntraced(function* <A>(
	options: OutboxOptions<A>,
): Effect.fn.Return<Outbox<A>, never, PersistedQueue.PersistedQueueFactory> {
	const schema = options.schema as Schema.Codec<A, unknown>;

	const queue = yield* PersistedQueue.make({
		name: options.name,
		schema,
		maxAttempts: options.maxAttempts,
		retrySchedule: options.retrySchedule,
	});

	const encodeUnknown = Schema.encodeUnknownEffect(Schema.toCodecJson(schema));
	const counter = yield* Effect.serviceOption(PgQueueDepth);
	const scheduled = yield* Effect.serviceOption(PgScheduledQueue);
	const store = yield* Effect.serviceOption(PersistedQueue.PersistedQueueStore);
	const managedStore = Option.isSome(store) && isPgQueueStore(store.value);

	const gauge = Metric.withAttributes(Metrics.queueDepth, {
		[MetricAttributes.queue]: options.name,
	});

	const depth: Effect.Effect<number, DataError> = Option.match(counter, {
		onNone: () =>
			Effect.fail(
				storageError(
					`The depth of ${options.name} needs the store layerPgQueues builds`,
					undefined,
				),
			),
		onSome: (depthStore) =>
			depthStore.depth(options.name).pipe(
				Effect.tap((waiting) => Metric.update(gauge, waiting)),
				Effect.mapError((error) =>
					storageError(`Failed to count ${options.name}`, error),
				),
			),
	});

	const publish = (
		message: A,
		publishOptions?: PublishOptions,
	): Effect.Effect<string, DataError> => {
		const deliverAt = publishOptions?.deliverAt;

		if (deliverAt === undefined) {
			const id = publishOptions?.id;

			const offer = queue
				.offer(message, { id })
				.pipe(
					Effect.mapError((error) =>
						storageError(`Failed to enqueue on ${options.name}`, error),
					),
				);

			if (id === undefined || Option.isNone(scheduled)) return offer;

			return scheduled.value.exists({ queue: options.name, id }).pipe(
				Effect.mapError((error) =>
					storageError(`Failed to enqueue on ${options.name}`, error),
				),
				Effect.flatMap((seen) => (seen ? Effect.succeed(id) : offer)),
			);
		}

		if (Option.isNone(scheduled) || Option.isNone(store)) {
			return Effect.fail(
				storageError(
					`Scheduling on ${options.name} needs the store layerPgQueues builds`,
					undefined,
				),
			);
		}

		if (Number.isNaN(deliverAt.getTime())) {
			return Effect.fail(
				storageError(`Invalid deliverAt for ${options.name}`, undefined),
			);
		}

		const id = publishOptions?.id ?? crypto.randomUUID();

		return encodeUnknown(message).pipe(
			Effect.flatMap((element) =>
				scheduled.value.schedule({
					queue: options.name,
					id,
					element,
					deliverAt,
				}),
			),
			Effect.as(id),
			Effect.mapError((error) =>
				storageError(`Failed to schedule on ${options.name}`, error),
			),
		);
	};

	const cancel = (id: string): Effect.Effect<boolean, DataError> => {
		if (Option.isNone(scheduled)) {
			return Effect.fail(
				storageError(
					`Cancelling on ${options.name} needs the store layerPgQueues builds`,
					undefined,
				),
			);
		}

		return scheduled.value
			.cancel({ queue: options.name, id })
			.pipe(
				Effect.mapError((error) =>
					storageError(`Failed to cancel ${id} on ${options.name}`, error),
				),
			);
	};

	const relay = <E, R>(
		deliver: (message: A, info: MessageInfo) => Effect.Effect<unknown, E, R>,
		relayOptions?: RelayOptions<A>,
	): Effect.Effect<never, never, R> => {
		const failureText = relayOptions?.failureText ?? "full";
		const onFailure = relayOptions?.onFailure;

		const delivering = (message: A, info: MessageInfo) =>
			deliver(message, info).pipe(
				Effect.catchCause((cause): Effect.Effect<never, unknown> => {
					if (Cause.hasInterruptsOnly(cause)) {
						return Effect.failCause(cause as Cause.Cause<never>);
					}

					const notify =
						onFailure === undefined
							? Effect.void
							: isolateHook(() => onFailure(cause, message, info));

					if (failureText !== "full") {
						const text = safeFormatFailure(cause, failureText);

						return Effect.andThen(
							notify,
							Effect.fail(makeDeliveryFailure(cause, text)),
						);
					}

					const next: Effect.Effect<never, unknown> =
						managedStore || deadLetterFromCause(cause) !== undefined
							? Effect.fail(makeDeliveryFailure(cause, undefined))
							: Effect.failCause(cause);

					return Effect.andThen(notify, next);
				}),
				Effect.withSpan(Spans.deliver, {
					attributes: {
						[SpanAttributes.queue]: options.name,
						[SpanAttributes.messageId]: info.id,
						[SpanAttributes.messageAttempts]: info.attempts,
					},
				}),
			);

		const failureBoundary = {
			failureText,
			onDecodeFailure:
				onFailure === undefined
					? undefined
					: (cause: Cause.Cause<unknown>, info: MessageInfo) =>
							onFailure(cause, undefined, info),
		};

		const worker = queue.take(delivering).pipe(
			Effect.provideService(PgQueueFailureBoundary, failureBoundary),
			Effect.catchCause((cause) => {
				if (Cause.hasInterruptsOnly(cause)) {
					return Effect.failCause(cause as Cause.Cause<never>);
				}

				const delivery = deliveryFailureFromCause(cause);

				const log =
					failureText === "full"
						? Effect.logWarning(
								`Delivery from ${options.name} failed`,
								delivery === undefined ? cause : delivery.cause,
							)
						: Effect.logWarning(
								`Delivery from ${options.name} failed: ${
									delivery?.text ?? safeFormatFailure(cause, failureText)
								}`,
							);

				// The queue has already scheduled the retry; the pause only
				// keeps a failing store from being hammered.
				return Effect.andThen(log, Effect.sleep("50 millis"));
			}),
			Effect.forever,
		);

		// Sampled by every relay: one that stopped would leave the gauge stale.
		const sampler = Option.isNone(counter)
			? Effect.never
			: depth.pipe(
					Effect.catch((error) =>
						failureText === "full"
							? Effect.logDebug(`Could not count ${options.name}`, error)
							: Effect.logDebug(
									`Could not count ${options.name}: ${safeFormatFailure(Cause.fail(error), failureText)}`,
								),
					),
					Effect.andThen(
						Effect.sleep(
							Duration.fromInputUnsafe(
								relayOptions?.sampleInterval ?? "5 seconds",
							),
						),
					),
					Effect.forever,
				);

		const scheduler =
			Option.isNone(scheduled) || Option.isNone(store)
				? Effect.never
				: Effect.gen(function* () {
						for (;;) {
							const moved = yield* scheduled.value
								.moveDue({ queue: options.name, offer: store.value.offer })
								.pipe(
									Effect.catchCause((cause) =>
										Cause.hasInterruptsOnly(cause)
											? Effect.failCause(cause as Cause.Cause<never>)
											: Effect.andThen(
													failureText === "full"
														? Effect.logWarning(
																`Scheduling relay for ${options.name} failed`,
																cause,
															)
														: Effect.logWarning(
																`Scheduling relay for ${options.name} failed: ${safeFormatFailure(cause, failureText)}`,
															),
													Effect.succeed(0),
												),
									),
								);

							if (moved < scheduled.value.batchSize) {
								yield* Effect.sleep(scheduled.value.pollInterval);
							}
						}
					});

		const workers = Array.from(
			{ length: Math.max(1, relayOptions?.concurrency ?? 1) },
			() => worker,
		);

		return Effect.forEach([sampler, scheduler, ...workers], (each) => each, {
			concurrency: "unbounded",
			discard: true,
		}).pipe(
			Effect.annotateLogs({
				module: "@lemol/framework/distributed-pg",
				queue: options.name,
			}),
		) as Effect.Effect<never, never, R>;
	};

	return {
		name: options.name,
		publish,
		cancel,
		relay,
		depth,
	};
});
