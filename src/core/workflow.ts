import type { Effect, Schema } from "effect"
import type { Aggregate, AggregateModel, DataError, Repository } from "./types"

export class WorkflowInternalError {
  readonly _tag = "WorkflowInternalError" as const
  readonly message: string
  constructor(message: string) {
    this.message = message
  }
}

/**
 * Domain errors stay in the error channel alongside the framework's own
 * failures so consumers can match on them exhaustively instead of parsing prose.
 */
export type WorkflowError<Error = never> =
  | WorkflowInternalError
  | DataError
  | Error

export interface WorkflowOutput<
  Id,
  State,
  Event,
  NextCommand = never,
  R = never,
> {
  readonly aggregate: Aggregate<Id, State>
  readonly events: ReadonlyArray<Event>
  readonly nextCommands?: ReadonlyArray<NextCommand>
  readonly postCommitEffects?: ReadonlyArray<Effect.Effect<void, never, R>>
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
>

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
) => WorkflowEffect<Id, State, Event, Error, R, NextCommand>

export interface WorkflowDef<
  Id,
  State,
  Event,
  Error,
  Command,
  Repo extends Repository<Id, State, Event>,
  R = never,
  NextCommand = never,
> {
  readonly model: AggregateModel<Id, State, Event, Error, Command, Repo>
  readonly runner: WorkflowRunner<
    Id,
    State,
    Event,
    Error,
    Command,
    R,
    NextCommand
  >
}

export function createDefineWorkflow<
  Id,
  State,
  Event,
  Error,
  Command,
  Repo extends Repository<Id, State, Event>,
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
  })
}
