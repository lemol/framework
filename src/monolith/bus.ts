import {
  type DataError,
  type EventHandlerDef,
  type Repository,
  type Tagged,
  type WorkflowDef,
  WorkflowInternalError,
} from "@lemol/framework/core"
import { Context, Effect, Layer, type Result } from "effect"

export type BusError<Error> = WorkflowInternalError | DataError | Error

export interface CommandBus<Command, Error = never> {
  readonly dispatch: (
    command: Command,
  ) => Effect.Effect<string, BusError<Error>>
}

export const CommandBus = <Command, Error = never>(identifier = "CommandBus") =>
  Context.Service<CommandBus<Command, Error>>(identifier)

export type EventListener<Event = unknown, R = never> = (
  events: ReadonlyArray<Event>,
) => Effect.Effect<void, DataError, R>

/**
 * `Id`, `State` and `Event` are unavoidably `any`: one registry holds workflows
 * for heterogeneous aggregates, and `Repository` is invariant in its id type so
 * `unknown` would reject every real repository. `Command`, `Error` and `R` are
 * all pinned, which is what the registry actually needs to check.
 */
type AnyWorkflowDef<Command, NextCommand, Error, R> = WorkflowDef<
  // biome-ignore lint/suspicious/noExplicitAny: heterogeneous aggregate ids
  any,
  // biome-ignore lint/suspicious/noExplicitAny: heterogeneous aggregate states
  any,
  // biome-ignore lint/suspicious/noExplicitAny: heterogeneous aggregate events
  any,
  Error,
  Command,
  // biome-ignore lint/suspicious/noExplicitAny: heterogeneous repositories
  any,
  R,
  NextCommand
>

/**
 * Keyed by command tag, so a command with no workflow — or a workflow filed
 * under the wrong tag — is a compile error rather than a runtime dispatch miss.
 */
export type WorkflowRegistry<Command extends Tagged, Error, R> = {
  readonly [T in Command["_tag"]]: AnyWorkflowDef<
    Extract<Command, { readonly _tag: T }>,
    Command,
    Error,
    R
  >
}

// biome-ignore lint/suspicious/noExplicitAny: handlers cover heterogeneous events
type AnyEventHandlerDef<R> = EventHandlerDef<any, R>

export interface CommandBusConfig<Command extends Tagged, Error, R> {
  readonly workflows: WorkflowRegistry<Command, Error, R>
  readonly eventHandlers?: ReadonlyArray<AnyEventHandlerDef<R>>
  readonly transactionalListeners?: ReadonlyArray<EventListener<unknown, R>>
  readonly postCommitListeners?: ReadonlyArray<EventListener<unknown, R>>
}

/** Scoped to a single root dispatch so concurrent dispatches cannot interleave. */
interface DispatchState<R> {
  readonly correlationId: string
  readonly events: Array<unknown>
  readonly postCommit: Array<Effect.Effect<void, never, R>>
}

export function makeCommandBusLayer<Command extends Tagged, Error, R>(
  config: CommandBusConfig<Command, Error, R>,
  busIdentifier = "CommandBus",
): Layer.Layer<CommandBus<Command, Error>, never, R> {
  return Layer.effect(
    CommandBus<Command, Error>(busIdentifier),
    Effect.gen(function* () {
      const context = yield* Effect.context<R>()

      const workflows = config.workflows as unknown as Record<
        string,
        AnyWorkflowDef<Command, Command, Error, R> | undefined
      >

      // The registry types repositories as `any`; recovering a concrete
      // signature here keeps the rest of the bus honestly typed.
      const repositoryOf = (
        workflow: AnyWorkflowDef<Command, Command, Error, R>,
      ): Effect.Effect<Repository<unknown, unknown, unknown>> =>
        Effect.service(workflow.model.repositoryService).pipe(
          Effect.provide(context),
        ) as Effect.Effect<Repository<unknown, unknown, unknown>>

      const handlersByTag = new Map<string, Array<AnyEventHandlerDef<R>>>()
      for (const handler of config.eventHandlers ?? []) {
        const existing = handlersByTag.get(handler.eventTag)
        if (existing) {
          existing.push(handler)
        } else {
          handlersByTag.set(handler.eventTag, [handler])
        }
      }

      const noWorkflow = (tag: string) =>
        new WorkflowInternalError(
          `No workflow registered for command tag: ${tag}`,
        )

      const dispatch = (
        command: Command,
        state: DispatchState<R>,
      ): Effect.Effect<string, BusError<Error>> => {
        const workflow = workflows[command._tag]
        if (!workflow) return Effect.fail(noWorkflow(command._tag))

        return Effect.gen(function* () {
          const output = yield* workflow
            .runner(command)
            .pipe(Effect.provide(context))

          const repo = yield* repositoryOf(workflow)

          yield* Effect.fromResult(
            repo.save(
              output.aggregate.id,
              output.aggregate.version,
              output.events,
              {
                correlationId: state.correlationId,
                causationId: command._tag,
                actor: null,
              },
            ),
          )

          if (output.events.length > 0) {
            state.events.push(...output.events)

            for (const listener of config.transactionalListeners ?? []) {
              yield* listener(output.events).pipe(Effect.provide(context))
            }

            for (const event of output.events) {
              const tag = (event as Tagged)._tag
              for (const handlerDef of handlersByTag.get(tag) ?? []) {
                const result = yield* handlerDef
                  .handler(event)
                  .pipe(Effect.provide(context))
                if (typeof result === "function") {
                  state.postCommit.push(
                    Effect.suspend(result).pipe(
                      Effect.catchCause((cause) =>
                        Effect.logError("Error in post-commit action", cause),
                      ),
                    ),
                  )
                }
              }
            }
          }

          for (const nextCommand of output.nextCommands ?? []) {
            yield* dispatch(nextCommand, state)
          }

          if (output.postCommitEffects) {
            state.postCommit.push(...output.postCommitEffects)
          }

          return output.aggregate.id as string
        })
      }

      const dispatchInTransaction = (
        command: Command,
      ): Effect.Effect<string, BusError<Error>> =>
        Effect.gen(function* () {
          const workflow = workflows[command._tag]
          if (!workflow) return yield* Effect.fail(noWorkflow(command._tag))

          const repo = yield* repositoryOf(workflow)

          const state: DispatchState<R> = {
            correlationId: crypto.randomUUID(),
            events: [],
            postCommit: [],
          }

          // The driver holds the transaction open only for the synchronous
          // duration of this thunk, hence `runSync`. `Effect.result` keeps the
          // typed failure intact so a domain error rolls back without becoming
          // a defect.
          const rootId = yield* Effect.fromResult(
            repo.transaction(() =>
              Effect.runSync(Effect.result(dispatch(command, state))),
            ) as Result.Result<string, BusError<Error>>,
          )

          if (state.events.length > 0) {
            for (const listener of config.postCommitListeners ?? []) {
              yield* listener(state.events).pipe(
                Effect.provide(context),
                Effect.catchCause((cause) =>
                  Effect.logError("Error in post-commit listener", cause),
                ),
              )
            }
          }

          for (const effect of state.postCommit) {
            yield* effect.pipe(Effect.provide(context))
          }

          return rootId
        })

      return { dispatch: dispatchInTransaction }
    }),
  )
}
