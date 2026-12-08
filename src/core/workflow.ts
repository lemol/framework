import { Effect, Result, type Schema } from "effect";
import type {
	Aggregate,
	AggregateModel,
	AnyRepository,
	DataError,
} from "./types";

export class WorkflowInternalError {
	readonly _tag = "WorkflowInternalError" as const;
	readonly message: string;
	constructor(message: string) {
		this.message = message;
	}
}

/**
 * Domain errors stay in the error channel alongside the framework's own
 * failures so consumers can match on them exhaustively instead of parsing prose.
 */
export type WorkflowError<Error = never> =
	| WorkflowInternalError
	| DataError
	| Error;

export interface WorkflowOutput<
	Id,
	State,
	Event,
	NextCommand = never,
	R = never,
> {
	readonly aggregate: Aggregate<Id, State>;
	readonly events: ReadonlyArray<Event>;
	readonly nextCommands?: ReadonlyArray<NextCommand>;
	readonly postCommitEffects?: ReadonlyArray<Effect.Effect<void, never, R>>;
}

export type WorkflowEffect<
	Id,
	State,
	Event,
	Error = never,
	R = never,
	NextCommand = never,
> = Effect.Effect<
	WorkflowOutput<Id, State, Event, NextCommand, R>,
	WorkflowError<Error>,
	R
>;

export type WorkflowRunner<
	Id,
	State,
	Event,
	Error,
	Command,
	R = never,
	NextCommand = never,
> = (
	command: Command,
) => WorkflowEffect<Id, State, Event, Error, R, NextCommand>;

export interface WorkflowDef<
	Id,
	State,
	Event,
	Error,
	Command,
	Repo extends AnyRepository<Id, State, Event>,
	R = never,
	NextCommand = never,
> {
	readonly model: AggregateModel<Id, State, Event, Error, Command, Repo>;
	readonly runner: WorkflowRunner<
		Id,
		State,
		Event,
		Error,
		Command,
		R,
		NextCommand
	>;
}

export function createDefineWorkflow<
	Id,
	State,
	Event,
	Error,
	Command,
	Repo extends AnyRepository<Id, State, Event>,
>(model: AggregateModel<Id, State, Event, Error, Command, Repo>) {
	return <C extends Command, R = never, NextCommand = never>(
		commandSchema: Schema.Schema<C>,
		runner: (
			command: C,
		) => WorkflowEffect<Id, State, Event, Error, R, NextCommand>,
	): WorkflowDef<Id, State, Event, Error, C, Repo, R, NextCommand> => ({
		model: {
			...model,
			commands: commandSchema,
		},
		runner,
	});
}

/**
 * The workflow most commands need: load the aggregate, let the model decide,
 * hand the bus what to persist. Works over either repository shape.
 */
export function decideWorkflow<
	Id,
	State,
	Event,
	Error,
	Command,
	Repo extends AnyRepository<Id, State, Event>,
	C extends Command,
>(
	model: AggregateModel<Id, State, Event, Error, Command, Repo>,
	commandSchema: Schema.Schema<C>,
	aggregateId: (command: C) => Id,
): WorkflowDef<Id, State, Event, Error, C, Repo, Repo> {
	return {
		model: { ...model, commands: commandSchema },
		runner: Effect.fnUntraced(function* (command: C) {
			const repository = yield* Effect.service(model.repositoryService);
			const loaded = repository.load(aggregateId(command));

			const aggregate = yield* Result.isResult(loaded)
				? Effect.fromResult(loaded)
				: loaded;

			const events = yield* Effect.fromResult(
				model.decide(aggregate.state, command),
			);

			return { aggregate, events };
		}),
	};
}
