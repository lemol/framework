import {
	type DataError,
	type FailureText,
	MetricAttributes,
	type Protection,
	type SubjectForgotten,
	Metrics,
	SpanAttributes,
	Spans,
	consumerPrivacy,
	makeAggregateIdFormatter,
	registerPrivacyConsumer,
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
import { type SqlError, isSqlError } from "effect/sql/SqlError";
import {
	type MessagePart,
	type MessageSealer,
	bindMessageProtection,
	messageForgotten,
	wholeMessage,
} from "./protection";
import {
	PgQueueFailureBoundary,
	deadLetter,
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
import {
	PgMessageSubjects,
	installPgMessageSubjects,
	layerPgMessageSubjects,
} from "./subjects";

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
	/**
	 * The values table a `keptApart()` queue writes to, as
	 * `layerPgKeptValues` names it; `personal_values` by default. Pruning a
	 * message deletes the rows it owns there, whichever process prunes it.
	 */
	readonly keptValuesTable?: string | undefined;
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
	| PgScheduledQueue
	| PgMessageSubjects,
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
		Layer.merge(layerPgMessageSubjects(options)),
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
			Effect.andThen(
				installPgScheduledQueue(options),
				installPgMessageSubjects(options),
			),
		),
	);

export interface OutboxOptions<A, R = never> {
	/** Names the queue; publishers and relays with one name share it. */
	readonly name: string;
	readonly schema: Schema.Codec<A, any>;
	/**
	 * How the message's declared fields are stored: `encrypted()` seals each
	 * under its subject's key; `keptApart()` writes each to the values table,
	 * owned by the message (`messageOwner`), in the publish's transaction,
	 * and deletes them in the transaction that completes the message or
	 * cancels its schedule. A failed message keeps them until the cleanup
	 * prunes it, which deletes them in the same transaction, or one of its
	 * subjects is forgotten, which deletes the message and every row it owns.
	 * Every declared field names the field of the message that holds its
	 * subject's id. A message is
	 * indexed by its subjects when it is published, `forget` deletes the
	 * subject's messages not yet delivered, and one whose subject is
	 * forgotten meanwhile is not delivered: see `RelayOptions.onForgotten`.
	 * Needs the store `layerPgQueues` builds.
	 */
	readonly protect?: Protection<R> | undefined;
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
	 * Why `failureText` is weaker than the preset in force asks: required
	 * for it under a preset, and listed by `describePrivacy` with it.
	 */
	readonly failureTextReason?: string | undefined;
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
	/**
	 * Told about a protected message that is not delivered because a subject
	 * of it is forgotten: its key is gone, and `message` holds the erased
	 * values in place of the declared ones. The message is then done, and not
	 * tried again. Defaults to a line in the log.
	 */
	readonly onForgotten?:
		| ((
				message: A,
				error: SubjectForgotten,
				info: MessageInfo,
		  ) => Effect.Effect<unknown>)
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

export const makeOutbox = <A, R = never>(
	options: OutboxOptions<A, R>,
): Effect.Effect<Outbox<A>, never, PersistedQueue.PersistedQueueFactory | R> =>
	makeOutboxOf(
		options,
		options.protect === undefined
			? undefined
			: { protect: options.protect, part: wholeMessage(options.schema) },
	);

/**
 * `makeOutbox`, with the part of the message its protection is about: the
 * command queue protects the command, not the envelope it travels in.
 */
export const makeOutboxOf = Effect.fnUntraced(function* <A, R = never>(
	options: Omit<OutboxOptions<A, R>, "protect">,
	protection:
		| { readonly protect: Protection<R>; readonly part: MessagePart }
		| undefined,
): Effect.fn.Return<
	Outbox<A>,
	never,
	PersistedQueue.PersistedQueueFactory | R
> {
	const schema = options.schema as Schema.Codec<A, unknown>;

	const sealer: MessageSealer | undefined =
		protection === undefined
			? undefined
			: yield* bindMessageProtection(
					options.name,
					protection.protect,
					protection.part,
				);

	// A queue whose messages declare personal fields is a consumer of a
	// declared source: held to the preset in force, if any.
	const consumer = {
		place: options.name,
		kind: "outbox" as const,
		sources: [{ aggregateType: options.name, events: options.schema }],
	};

	yield* registerPrivacyConsumer(consumer);

	// Protected, the queue holds sealed JSON: the outbox decodes it itself,
	// once it is opened.
	const queue = yield* PersistedQueue.make({
		name: options.name,
		schema: (sealer === undefined ? schema : Schema.Json) as Schema.Codec<
			A,
			unknown
		>,
		maxAttempts: options.maxAttempts,
		retrySchedule: options.retrySchedule,
	});

	const encodeUnknown = Schema.encodeUnknownEffect(Schema.toCodecJson(schema));
	const decodeUnknown = Schema.decodeUnknownEffect(Schema.toCodecJson(schema));
	const client = yield* Effect.serviceOption(SqlClient);
	const subjects = yield* Effect.serviceOption(PgMessageSubjects);
	const counter = yield* Effect.serviceOption(PgQueueDepth);
	const scheduled = yield* Effect.serviceOption(PgScheduledQueue);
	const store = yield* Effect.serviceOption(PersistedQueue.PersistedQueueStore);
	const pgStore = Option.filter(store, isPgQueueStore);
	const managedStore = Option.isSome(pgStore);

	if (sealer !== undefined && Option.isSome(pgStore)) {
		pgStore.value.registerCleanup(options.name, sealer.remove);
	}

	if (
		sealer !== undefined &&
		(!managedStore ||
			Option.isNone(client) ||
			Option.isNone(subjects) ||
			Option.isNone(scheduled))
	) {
		return yield* Effect.die(
			new Error(
				`A protected ${options.name} needs the store layerPgQueues builds: it indexes each message by its subjects`,
			),
		);
	}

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

	/**
	 * Seals, stores and indexes in one transaction: the subject's key row is
	 * read `FOR SHARE` there, so a `forget` either waits for the message and
	 * deletes it, or has destroyed the key and the publish is refused.
	 */
	const publishSealed = (
		seal: MessageSealer,
		message: A,
		publishOptions?: PublishOptions,
	): Effect.Effect<string, DataError> => {
		const deliverAt = publishOptions?.deliverAt;

		if (deliverAt !== undefined && Number.isNaN(deliverAt.getTime())) {
			return Effect.fail(
				storageError(`Invalid deliverAt for ${options.name}`, undefined),
			);
		}

		const sql = Option.getOrThrow(client);
		const queueStore = Option.getOrThrow(pgStore);
		const offer = queueStore.offer;
		const schedule = Option.getOrThrow(scheduled);
		const index = Option.getOrThrow(subjects);
		const custom = publishOptions?.id;
		const id = custom ?? crypto.randomUUID();

		const failed =
			(message: string) =>
			(error: unknown): DataError =>
				storageError(message, error);

		return Effect.gen(function* () {
			if (custom !== undefined) {
				yield* sql`SELECT pg_advisory_xact_lock(hashtext(${options.name}), hashtext(${id}))`;

				if (yield* queueStore.exists(options.name, id)) return id;

				const seen = yield* schedule
					.exists({ queue: options.name, id })
					.pipe(
						Effect.mapError(failed(`Failed to enqueue on ${options.name}`)),
					);

				if (seen) return id;
			}

			const json = yield* encodeUnknown(message).pipe(
				Effect.mapError(
					failed(`Failed to encode a message of ${options.name}`),
				),
			);

			const sealed = yield* seal.seal(json as Schema.Json, id);

			if (deliverAt === undefined) {
				yield* offer({
					name: options.name,
					id,
					element: sealed.element,
					isCustomId: custom !== undefined,
				}).pipe(
					Effect.mapError(failed(`Failed to enqueue on ${options.name}`)),
				);
			} else {
				yield* schedule
					.schedule({
						queue: options.name,
						id,
						element: sealed.element,
						deliverAt,
					})
					.pipe(
						Effect.mapError(failed(`Failed to schedule on ${options.name}`)),
					);
			}

			yield* index
				.index({ queue: options.name, id, subjects: sealed.subjects })
				.pipe(
					Effect.mapError(failed(`Failed to index ${id} on ${options.name}`)),
				);

			return id;
		}).pipe(
			sql.withTransaction,
			Effect.catchIf(isSqlError, (error) =>
				Effect.fail(failed(`Failed to enqueue on ${options.name}`)(error)),
			),
		);
	};

	const publish = (
		message: A,
		publishOptions?: PublishOptions,
	): Effect.Effect<string, DataError> => {
		if (sealer !== undefined) {
			return publishSealed(sealer, message, publishOptions);
		}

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

		const cancelling = Effect.gen(function* () {
			const cancelled = yield* scheduled.value.cancel({
				queue: options.name,
				id,
			});

			if (cancelled && sealer !== undefined) yield* sealer.remove(id);

			return cancelled;
		});

		return (
			Option.isSome(client)
				? client.value.withTransaction(cancelling)
				: cancelling
		).pipe(
			Effect.mapError((error) =>
				storageError(`Failed to cancel ${id} on ${options.name}`, error),
			),
		);
	};

	const relay = <E, R>(
		deliver: (message: A, info: MessageInfo) => Effect.Effect<unknown, E, R>,
		relayOptions?: RelayOptions<A>,
	): Effect.Effect<never, never, R> =>
		// Held to the preset in force before anything is delivered.
		Effect.flatMap(
			consumerPrivacy({
				...consumer,
				failureText: relayOptions?.failureText,
				failureTextReason: relayOptions?.failureTextReason,
				aggregateIds: makeAggregateIdFormatter(),
			}),
			({ failureText }) => relayWith(failureText, deliver, relayOptions),
		);

	const relayWith = <E, R>(
		failureText: FailureText,
		deliver: (message: A, info: MessageInfo) => Effect.Effect<unknown, E, R>,
		relayOptions?: RelayOptions<A>,
	): Effect.Effect<never, never, R> => {
		const onFailure = relayOptions?.onFailure;

		const failing = (
			cause: Cause.Cause<unknown>,
			message: A | undefined,
			info: MessageInfo,
		): Effect.Effect<never, unknown> => {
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
		};

		const delivering = (message: A, info: MessageInfo) =>
			deliver(message, info).pipe(
				Effect.catchCause((cause) => failing(cause, message, info)),
				Effect.withSpan(Spans.deliver, {
					attributes: {
						[SpanAttributes.queue]: options.name,
						[SpanAttributes.messageId]: info.id,
						[SpanAttributes.messageAttempts]: info.attempts,
					},
				}),
			);

		const onForgotten =
			relayOptions?.onForgotten ??
			((_message: A, error: SubjectForgotten) => Effect.logInfo(error.message));

		/**
		 * Opens a sealed message, then delivers it, or not: one whose subject
		 * is forgotten is done once `onForgotten` was told. One that opens but
		 * does not decode is set aside at once, as the queue does with an
		 * element it cannot decode.
		 */
		const opening = (seal: MessageSealer) => (element: A, info: MessageInfo) =>
			seal.open(element as Schema.Json, info.id).pipe(
				Effect.catchCause((cause) => failing(cause, undefined, info)),
				Effect.flatMap((opened) => {
					if (opened.payload === undefined) {
						return Effect.logInfo(
							messageForgotten(options.name, info.id).message,
						);
					}

					return decodeUnknown(opened.payload).pipe(
						Effect.catchCause((cause) =>
							Cause.hasInterruptsOnly(cause)
								? Effect.failCause(cause as Cause.Cause<never>)
								: Effect.fail(deadLetter(cause)),
						),
						Effect.flatMap((message) =>
							opened.forgotten
								? isolateHook(() =>
										onForgotten(
											message,
											messageForgotten(options.name, info.id),
											info,
										),
									)
								: delivering(message, info),
						),
					);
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

		const worker = queue
			.take(sealer === undefined ? delivering : opening(sealer))
			.pipe(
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
