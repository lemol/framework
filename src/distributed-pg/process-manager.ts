import {
	type DataError,
	type EventSource,
	type Projection,
	type ProjectionSource,
	type StoredEvent,
	type Tagged,
	applyProjection,
	projectionSource,
	projectionInterest,
} from "@lemol/framework/core";
import type { EventPartition } from "@lemol/framework/eventstore-pg";
import {
	type PgSubscription,
	type RunOptions,
	makePgSubscription,
} from "@lemol/framework/utils-pg";
import { Effect, Layer, Option, Schema } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";
import type { CommandQueue } from "./commands";

type Emit<Command> = (
	stored: StoredEvent,
	commands: ReadonlyArray<Command>,
) => Effect.Effect<void, DataError>;

/**
 * Keyed by event tag: what the process decides to do next when it sees the
 * event. A handler answers with commands — none is a fine answer — either
 * directly or as an effect when deciding takes a lookup.
 */
export type ReactionHandlers<Event extends Tagged, Command, E, R> = {
	readonly [T in Event["_tag"]]?: (
		event: Extract<Event, { readonly _tag: T }>,
		stored: StoredEvent,
	) => ReadonlyArray<Command> | Effect.Effect<ReadonlyArray<Command>, E, R>;
};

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
					| ReadonlyArray<Command>
					| Effect.Effect<ReadonlyArray<Command>, E, R>)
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

const Metadata = Schema.Struct({
	correlationId: Schema.optional(Schema.String),
	actor: Schema.optional(Schema.NullOr(Schema.String)),
});

const decodeMetadata = Schema.decodeUnknownOption(Metadata);

/**
 * A process manager — a saga's coordinator: it follows the log and answers
 * events with commands, across aggregates and over any length of time.
 *
 * The commands are enqueued in the transaction that advances the checkpoint,
 * so an event is answered exactly once however the process is interrupted, and
 * each command's id derives from the event that caused it, so even a rewound
 * process cannot issue one twice. Commands carry the event's correlation id
 * and name the event as their cause.
 */
export const makeProcessManager = <Command, E = never, R = never>(
	config: ProcessManagerConfig<Command, E, R>,
): Effect.Effect<PgSubscription<E | DataError, R>, DataError, SqlClient> => {
	const process: Projection<E | DataError, R> = {
		name: config.name,
		sources: config.on.map((reaction, index) =>
			reaction((stored, commands) => {
				const metadata = Option.getOrUndefined(decodeMetadata(stored.metadata));

				return Effect.forEach(
					commands,
					(command, position) =>
						config.queue.enqueue(command, {
							id: `${config.name}:${stored.eventId}:${index}.${position}`,
							correlationId: metadata?.correlationId,
							causationId: stored.eventId,
							actor: metadata?.actor ?? undefined,
						}),
					{ discard: true },
				);
			}),
		),
	};

	const interest = projectionInterest(process);

	return makePgSubscription<E | DataError, R>({
		name: config.name,
		handle: (event) => applyProjection(process, event),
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

			yield* Effect.forkScoped(manager.run(options));
		}),
	);
