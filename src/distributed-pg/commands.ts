import {
	type BusError,
	type CommandBus,
	type DataError,
	type DispatchContext,
	type DispatchOptions,
	dispatchWithoutActorMessage,
	type FailureText,
	type Protection,
	PrivacySettings,
	bindConsumerPrivacy,
	checkConsumerPrivacy,
	consumerPrivacyOf,
	storageError,
	storedContext,
} from "@lemol/framework/core";
import type { PgCommandBus } from "@lemol/framework/monolith-pg";
import {
	Cause,
	type Context,
	Effect,
	Layer,
	Option,
	Predicate,
	type Schedule,
	Schema,
} from "effect";
import type * as PersistedQueue from "effect/persistence/PersistedQueue";
import { type MessageInfo, type Outbox, makeOutboxOf } from "./outbox";
import type { MessagePart } from "./protection";
import { isolateHook, safeFormatFailure } from "./queue-store";

export const DEFAULT_COMMAND_QUEUE = "commands";

export interface CommandQueueOptions<Command, R = never> {
	/** Names the queue; every producer and worker of one name shares it. */
	readonly name?: string | undefined;
	readonly commands: Schema.Codec<Command, any>;
	/**
	 * How the command's declared fields are stored while it waits:
	 * `encrypted()` seals each under its subject's key, as an event's are;
	 * `keptApart()` keeps each in the values table until the command is
	 * done. Each declared field names its subject field. The rest of the
	 * envelope — the actor, the correlation and the context — stays in the
	 * clear. A command whose subject is forgotten before a worker reads it is
	 * not dispatched: `onRejected` is told with `SubjectForgotten`, and the
	 * command is done. See `OutboxOptions.protect`.
	 */
	readonly protect?: Protection<R> | undefined;
	/** Attempts before a command that keeps failing is set aside. Defaults to 10. */
	readonly maxAttempts?: number | undefined;
	readonly retrySchedule?: Schedule.Schedule<any, number> | undefined;
}

export interface EnqueueOptions extends DispatchOptions {
	/**
	 * Identifies the command: a second one with the same id is dropped, and the
	 * id, prefixed with the queue's name, is the idempotency key of its
	 * dispatch. Derive it from the cause
	 * — a request id, an event id — and a retried producer cannot double up.
	 */
	readonly id?: string | undefined;
	/**
	 * When the command becomes due. Until then it waits in the schedule table
	 * and can be withdrawn with `cancel`; once due, a worker moves it into the
	 * queue under the same id.
	 */
	readonly deliverAt?: Date | undefined;
}

export interface CommandWorkerOptions<Command, Error> {
	/** Commands dispatched at once by this process. Defaults to 1. */
	readonly concurrency?: number | undefined;
	/**
	 * Whether a failed dispatch is worth another attempt. By default only a
	 * storage failure or a version conflict is: a command the domain refused
	 * will be refused again.
	 */
	readonly retryWhen?: ((error: BusError<Error>) => boolean) | undefined;
	/**
	 * Told about a command that will not be tried again: one the domain
	 * refused, or one whose subject is forgotten (`SubjectForgotten`, with
	 * the erased values in place of the declared ones), which is then done,
	 * or one that failed on its last attempt, which the queue sets aside as
	 * failed. This is where giving up becomes
	 * something else — a compensating command, a notification. It may run more
	 * than once. Defaults to a warning in the log.
	 */
	readonly onRejected?:
		| ((
				command: Command,
				error: BusError<Error>,
				info: MessageInfo,
		  ) => Effect.Effect<unknown>)
		| undefined;
	/**
	 * What is kept about a command failure in `effect_queue.last_failure`, the
	 * relay's warnings, and the default rejection warning. Defaults to `"full"`,
	 * or, under a preset, to the preset's for commands that declare personal
	 * fields.
	 */
	readonly failureText?: FailureText | undefined;
	/**
	 * Why `failureText` is weaker than the preset in force asks: required
	 * for it under a preset, and listed by `describePrivacy` with it.
	 */
	readonly failureTextReason?: string | undefined;
	/**
	 * Called with the full failure `cause`, the decoded command (or `undefined`
	 * when the stored row could not be decoded) and its delivery info on each
	 * failed delivery attempt or terminal command rejection.
	 */
	readonly onFailure?:
		| ((
				cause: Cause.Cause<unknown>,
				command: Command | undefined,
				info: MessageInfo,
		  ) => Effect.Effect<unknown, unknown>)
		| undefined;
}

/**
 * Commands that outlive the process that issued them. Enqueueing commits with
 * the caller's transaction; workers anywhere dispatch each command through the
 * command bus exactly once, in effect — delivery is at least once, and the
 * command's id as idempotency key turns a redelivery into a no-op.
 */
export interface CommandQueue<Command> {
	readonly name: string;
	readonly enqueue: (
		command: Command,
		options?: EnqueueOptions,
	) => Effect.Effect<string, DataError>;
	/**
	 * Withdraws a scheduled command that is not yet due and reports whether it
	 * did.
	 */
	readonly cancel: (id: string) => Effect.Effect<boolean, DataError>;
	/** The idempotency key a worker dispatches the command of that id under. */
	readonly idempotencyKey: (id: string) => string;
	/** Dispatches queued commands through `bus` until interrupted. */
	readonly work: <Error>(
		bus: PgCommandBus<Command, Error>,
		options?: CommandWorkerOptions<Command, Error>,
	) => Effect.Effect<never>;
	/**
	 * The queue behind the bus contract: `dispatch` enqueues and resolves to the
	 * command's id instead of an aggregate's. Code written against `CommandBus`
	 * moves from running a command to deferring it by a change of wiring.
	 */
	readonly bus: CommandBus<Command>;
	/** Commands not done yet; see `Outbox.depth`. */
	readonly depth: Effect.Effect<number, DataError>;
}

const retryable = (error: unknown) =>
	Predicate.isTagged(error, "StorageError") ||
	Predicate.isTagged(error, "ConcurrencyConflict");

const envelopeOf = <Command>(commands: Schema.Codec<Command, any>) =>
	Schema.Struct({
		command: commands as Schema.Codec<Command, unknown>,
		actor: Schema.optional(Schema.String),
		correlationId: Schema.optional(Schema.String),
		causationId: Schema.optional(Schema.String),
		context: Schema.optional(
			Schema.Record(
				Schema.String,
				Schema.Union([
					Schema.String,
					Schema.Number,
					Schema.Boolean,
					Schema.Null,
				]),
			),
		),
	});

/** The command inside the envelope it travels in. */
const commandPart = (commands: Schema.Top): MessagePart => ({
	schema: commands,
	read: (envelope) =>
		(envelope as { readonly command: Schema.Json } | null)?.command ?? null,
	write: (envelope, command) => ({
		...(envelope as Record<string, Schema.Json>),
		command,
	}),
});

export const makeCommandQueue = Effect.fnUntraced(function* <
	Command,
	R = never,
>(
	options: CommandQueueOptions<Command, R>,
): Effect.fn.Return<
	CommandQueue<Command>,
	never,
	PersistedQueue.PersistedQueueFactory | R
> {
	type Envelope = {
		readonly command: Command;
		readonly actor?: string | undefined;
		readonly correlationId?: string | undefined;
		readonly causationId?: string | undefined;
		readonly context?: DispatchContext | undefined;
	};

	const envelope = envelopeOf(options.commands) as unknown as Schema.Codec<
		Envelope,
		any
	>;

	const outbox: Outbox<Envelope> = yield* makeOutboxOf<Envelope, R>(
		{
			name: options.name ?? DEFAULT_COMMAND_QUEUE,
			schema: envelope,
			maxAttempts: options.maxAttempts,
			retrySchedule: options.retrySchedule,
		},
		options.protect === undefined
			? undefined
			: { protect: options.protect, part: commandPart(options.commands) },
	);

	// The queue's consumer, as the preset in force held it when it was built.
	const privacy = consumerPrivacyOf(outbox)!;

	const maxAttempts = options.maxAttempts ?? 10;

	// Idempotency keys are one namespace per bus. Prefixed, a command's key
	// cannot meet a caller's own, nor another queue's command with the same id.
	const idempotencyKey = (id: string) => `${outbox.name}:${id}`;

	const enqueue = (
		command: Command,
		enqueueOptions?: EnqueueOptions,
	): Effect.Effect<string, DataError> =>
		Effect.flatMap(Effect.serviceOption(PrivacySettings), (preset) => {
			if (
				Option.isSome(preset) &&
				preset.value.requiresActor() &&
				(enqueueOptions?.actor === undefined || enqueueOptions.actor === "")
			) {
				return Effect.fail(
					storageError(
						dispatchWithoutActorMessage(preset.value.preset),
						undefined,
					),
				);
			}

			return outbox.publish(
				{
					command,
					actor: enqueueOptions?.actor,
					correlationId: enqueueOptions?.correlationId,
					causationId: enqueueOptions?.causationId,
					context: storedContext(enqueueOptions?.context),
				},
				{ id: enqueueOptions?.id, deliverAt: enqueueOptions?.deliverAt },
			);
		});

	const work = <Error>(
		bus: PgCommandBus<Command, Error>,
		workOptions?: CommandWorkerOptions<Command, Error>,
	): Effect.Effect<never> =>
		// Held to the preset its queue was built under before anything is
		// delivered; the relay is given what the worker was, and holds it alike.
		Effect.flatMap(privacy.resolve(workOptions), ({ failureText }) =>
			workWith(failureText, bus, workOptions),
		);

	const workWith = <Error>(
		failureText: FailureText,
		bus: PgCommandBus<Command, Error>,
		workOptions?: CommandWorkerOptions<Command, Error>,
	): Effect.Effect<never> => {
		const retryWhen = workOptions?.retryWhen ?? retryable;
		const onFailure = workOptions?.onFailure;

		const onRejected =
			workOptions?.onRejected ??
			((_command, error, info) =>
				failureText === "full"
					? Effect.logWarning(`Command ${info.id} was rejected`, error)
					: Effect.logWarning(
							`Command ${info.id} was rejected: ${safeFormatFailure(Cause.fail(error), failureText)}`,
						));

		return outbox.relay(
			(envelope, info) =>
				bus
					.dispatch(envelope.command, {
						idempotencyKey: idempotencyKey(info.id),
						actor: envelope.actor,
						correlationId: envelope.correlationId,
						causationId: envelope.causationId,
						context: envelope.context,
					})
					.pipe(
						Effect.catchCause((cause) => {
							const error = Cause.findErrorOption(cause);

							if (Option.isNone(error)) return Effect.failCause(cause);

							const rejected = onRejected(envelope.command, error.value, info);

							if (!retryWhen(error.value)) {
								const notify =
									onFailure === undefined
										? Effect.void
										: isolateHook(() =>
												onFailure(cause, envelope.command, info),
											);

								return Effect.andThen(notify, rejected);
							}

							// Out of attempts: say so, then fail, so the queue sets the
							// command aside as failed rather than done.
							return info.attempts >= maxAttempts
								? Effect.andThen(rejected, Effect.fail(error.value))
								: Effect.fail(error.value);
						}),
						Effect.withSpan("CommandQueue.work", {
							attributes: { queue: outbox.name, command: info.id },
						}),
					),
			{
				concurrency: workOptions?.concurrency,
				failureText: workOptions?.failureText,
				failureTextReason: workOptions?.failureTextReason,
				onFailure:
					onFailure === undefined
						? undefined
						: (cause, envelope, info) =>
								onFailure(cause, envelope?.command, info),
				onForgotten: (envelope, error, info) =>
					onRejected(envelope.command, error, info),
			},
		);
	};

	return bindConsumerPrivacy(
		{
			name: outbox.name,
			enqueue,
			cancel: outbox.cancel,
			work,
			idempotencyKey,
			bus: { dispatch: enqueue },
			depth: outbox.depth,
		},
		privacy,
	);
});

/**
 * Runs command workers for as long as the layer lives. Put it on as many
 * instances as the load needs: they share the queue and never take the same
 * command at the same time.
 */
export const layerCommandWorkers = <Command, Error, Id, R = never>(
	queue: CommandQueueOptions<Command, R>,
	bus: Context.Key<Id, PgCommandBus<Command, Error>>,
	options?: CommandWorkerOptions<Command, Error>,
): Layer.Layer<never, never, Id | PersistedQueue.PersistedQueueFactory | R> =>
	Layer.effectDiscard(
		Effect.gen(function* () {
			const commands = yield* makeCommandQueue(queue);
			const dispatcher = yield* Effect.service(bus);

			// A setting the preset refuses fails the layer, not the fiber.
			yield* checkConsumerPrivacy(commands, options);
			yield* Effect.forkScoped(commands.work(dispatcher, options));
		}),
	);
