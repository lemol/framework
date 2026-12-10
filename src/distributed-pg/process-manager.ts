import {
	type DataError,
	type EventSource,
	type Projection,
	type ProjectionSource,
	type StoredEvent,
	type Tagged,
	applyProjection,
	aggregateIdFormatterOf,
	checkConsumerPrivacy,
	projectionUnderPrivacy,
	eventMetadata,
	prepareProjection,
	projectionSource,
	readingAs,
	projectionInterest,
	storageError,
} from "@lemol/framework/core";
import type { EventPartition } from "@lemol/framework/eventstore-pg";
import {
	type PgSubscription,
	type RunOptions,
	makePgSubscription,
} from "@lemol/framework/utils-pg";
import { Duration, Effect, Layer, Option, Predicate } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import type { CommandQueue } from "./commands";

/**
 * A command a reaction issues for later: it waits in the schedule table until
 * `after` has passed since the event occurred, and until then `cancel` can
 * withdraw it.
 */
export interface DelayedCommand<Command> {
	readonly command: Command;
	/** Measured from the event's `occurredAt`, so a replay lands on the same time. */
	readonly after: Duration.Input;
	/**
	 * Names the command, to cancel it by: its id becomes
	 * `processCommandId(<process name>, id)`. Derive it from the event — an
	 * order's id, say — so a replay names the same command; a second one with
	 * the same name is dropped. Without it the command has the id every
	 * command a process issues has, `<name>:<eventId>:<reaction>.<position>`.
	 */
	readonly id?: string | undefined;
}

/** What a reaction answers an event with: a command for now, or one for later. */
export type ReactionCommand<Command> = Command | DelayedCommand<Command>;

type Emit<Command> = (
	stored: StoredEvent,
	commands: ReadonlyArray<ReactionCommand<Command>>,
) => Effect.Effect<void, DataError>;

/**
 * Keyed by event tag: what the process decides to do next when it sees the
 * event. A handler answers with commands — none is a fine answer — either
 * directly or as an effect when deciding takes a lookup. An answer of the
 * shape `{ command, after }` schedules the command for later; a command is
 * told from it by its `_tag`.
 */
export type ReactionHandlers<Event extends Tagged, Command, E, R> = {
	readonly [T in Event["_tag"]]?: (
		event: Extract<Event, { readonly _tag: T }>,
		stored: StoredEvent,
	) =>
		| ReadonlyArray<ReactionCommand<Command>>
		| Effect.Effect<ReadonlyArray<ReactionCommand<Command>>, E, R>;
};

/**
 * The id a process manager gives a delayed command it named: what
 * `CommandQueue.cancel` takes to withdraw it.
 */
export const processCommandId = (process: string, id: string): string =>
	`${process}:${id}`;

const isDelayed = <Command>(
	answer: ReactionCommand<Command>,
): answer is DelayedCommand<Command> =>
	typeof answer === "object" &&
	answer !== null &&
	!("_tag" in answer) &&
	"command" in answer &&
	"after" in answer;

/** One source with its handlers, waiting to be told where commands go. */
export type Reaction<Command, E = never, R = never> = (
	emit: Emit<Command>,
) => ProjectionSource<E | DataError, R>;

export function react<Event extends Tagged, Command, E = never, R = never>(
	source: EventSource<Event>,
	handlers: ReactionHandlers<Event, Command, E, R>,
): Reaction<Command, E, R> {
	const byTag = handlers as Readonly<
		Record<
			string,
			| ((
					event: Event,
					stored: StoredEvent,
			  ) =>
					| ReadonlyArray<ReactionCommand<Command>>
					| Effect.Effect<ReadonlyArray<ReactionCommand<Command>>, E, R>)
			| undefined
		>
	>;

	return (emit) =>
		projectionSource<Event, E | DataError, R>(
			source,
			Object.fromEntries(
				Object.entries(byTag)
					.filter(([, handler]) => handler !== undefined)
					.map(([tag, handler]) => [
						tag,
						(event: Event, stored: StoredEvent) => {
							const decided = handler?.(event, stored) ?? [];

							return Effect.flatMap(
								Effect.isEffect(decided) ? decided : Effect.succeed(decided),
								(commands) => emit(stored, commands),
							);
						},
					]),
			) as never,
		);
}

export interface ProcessManagerConfig<Command, E, R> {
	/** Names the checkpoint, and prefixes the id of every command it issues. */
	readonly name: string;
	readonly queue: CommandQueue<Command>;
	readonly on: ReadonlyArray<Reaction<Command, E, R>>;
	readonly batchSize?: number | undefined;
	/** Where a process with no checkpoint yet begins. Defaults to the beginning. */
	readonly startFrom?: "beginning" | "end" | undefined;
	readonly partition?: EventPartition | undefined;
	readonly eventsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
	readonly deadLettersTable?: string | undefined;
	readonly parkedAggregatesTable?: string | undefined;
}

/**
 * A process manager — a saga's coordinator: it follows the log and answers
 * events with commands, across aggregates and over any length of time.
 *
 * The commands are enqueued in the transaction that advances the checkpoint,
 * so an event is answered exactly once however the process is interrupted, and
 * each command's id derives from the event that caused it, so even a rewound
 * process cannot issue one twice. Commands carry the event's correlation id,
 * actor and context, and name the event as their cause: a reaction cannot
 * change who or why. A delayed command is scheduled in the
 * same transaction, under the same rules.
 */
export const makeProcessManager = <Command, E = never, R = never>(
	config: ProcessManagerConfig<Command, E, R>,
): Effect.Effect<PgSubscription<E | DataError, R>, DataError, SqlClient> => {
	const defined: Projection<E | DataError, R> = {
		name: config.name,
		sources: config.on.map((reaction, index) =>
			reaction((stored, commands) => {
				const metadata = eventMetadata(stored);

				// An empty correlation id is one the event was stored with, and
				// is passed on; only a missing one starts a chain of its own.
				const correlationId =
					Predicate.isObject(stored.metadata) &&
					Predicate.isString(stored.metadata.correlationId)
						? metadata.correlationId
						: undefined;

				return Effect.forEach(
					commands,
					(answer, position) => {
						const options = {
							id: `${config.name}:${stored.eventId}:${index}.${position}`,
							correlationId,
							causationId: stored.eventId,
							actor: metadata.actor ?? undefined,
							context: metadata.context,
						};

						if (!isDelayed(answer)) {
							return config.queue.enqueue(answer, options);
						}

						const after = Duration.fromInput(answer.after);

						if (Option.isNone(after) || !Duration.isFinite(after.value)) {
							return Effect.fail(
								storageError(
									`${config.name} answered ${stored.eventId} with a delay that is not a finite duration: ${String(answer.after)}`,
									undefined,
								),
							);
						}

						return config.queue.enqueue(answer.command, {
							...options,
							id:
								answer.id === undefined
									? options.id
									: processCommandId(config.name, answer.id),
							deliverAt: new Date(
								stored.occurredAt.getTime() + Duration.toMillis(after.value),
							),
						});
					},
					{ discard: true },
				);
			}),
		),
	};

	const interest = projectionInterest(defined);

	return Effect.gen(function* () {
		const client = yield* SqlClient;

		// Held to the preset in force, if any, when it is built: a source the
		// preset protects is read through its protection.
		const { projection: process, privacy } = yield* projectionUnderPrivacy(
			defined,
			{
				place: config.name,
				kind: "process-manager",
				face: "effect",
				aggregateIds: aggregateIdFormatterOf(client),
			},
		);

		return yield* makePgSubscription<E | DataError, R>({
			name: config.name,
			// The system reading for itself: what it opens is not recorded as a
			// read unless the access log is told to.
			handle: (event) =>
				readingAs("process-manager")(applyProjection(process, event)),
			prepare: (page) =>
				readingAs("process-manager")(
					Effect.map(
						prepareProjection(process, page),
						(apply) => (stored: StoredEvent) =>
							readingAs("process-manager")(apply(stored)),
					),
				),
			filter: {
				aggregateTypes: interest.aggregateTypes,
				eventTypes: interest.eventTypes,
				partition: config.partition,
			},
			batchSize: config.batchSize,
			startFrom: config.startFrom,
			eventsTable: config.eventsTable,
			checkpointsTable: config.checkpointsTable,
			deadLettersTable: config.deadLettersTable,
			parkedAggregatesTable: config.parkedAggregatesTable,
			privacy,
		});
	});
};

/** Runs a process manager for as long as the layer lives, on every instance that has it. */
export const layerProcessManager = <Command, E, R, RQ>(
	config: Omit<ProcessManagerConfig<Command, E, R>, "queue"> & {
		readonly queue: Effect.Effect<CommandQueue<Command>, never, RQ>;
	},
	options?: RunOptions,
): Layer.Layer<never, DataError, R | RQ | SqlClient> =>
	Layer.effectDiscard(
		Effect.gen(function* () {
			const queue = yield* config.queue;
			const manager = yield* makeProcessManager({ ...config, queue });

			// A setting the preset refuses fails the layer, not the fiber.
			yield* checkConsumerPrivacy(manager, options);
			yield* Effect.forkScoped(manager.run(options));
		}),
	);
