import {
	type DataError,
	type EventHandlerDef,
	type Repository,
	type StatementEventHandlerDef,
	type Tagged,
	type WorkflowDef,
	WorkflowInternalError,
} from "@lemol/framework/core";
import { concurrencyConflict, storageError } from "@lemol/framework/core";
import {
	type AsyncSQLiteRepository,
	type BatchStatement,
	SqliteAsyncDatabase,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import { Context, Effect, Layer, Result } from "effect";

export type BusError<Error> = WorkflowInternalError | DataError | Error;

export interface CommandBus<Command, Error = never> {
	readonly dispatch: (
		command: Command,
	) => Effect.Effect<string, BusError<Error>>;
}

export const CommandBus = <Command, Error = never>(identifier = "CommandBus") =>
	Context.Service<CommandBus<Command, Error>>(identifier);

export type EventListener<Event = unknown, R = never> = (
	events: ReadonlyArray<Event>,
) => Effect.Effect<void, DataError, R>;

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
>;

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
	>;
};

// biome-ignore lint/suspicious/noExplicitAny: handlers cover heterogeneous events
type AnyEventHandlerDef<R> = EventHandlerDef<any, R>;

// biome-ignore lint/suspicious/noExplicitAny: handlers cover heterogeneous events
type AnyStatementEventHandlerDef<R> = StatementEventHandlerDef<any, R>;

export interface CommandBusConfig<Command extends Tagged, Error, R> {
	readonly workflows: WorkflowRegistry<Command, Error, R>;
	readonly eventHandlers?: ReadonlyArray<AnyEventHandlerDef<R>>;
	readonly transactionalListeners?: ReadonlyArray<EventListener<unknown, R>>;
	readonly postCommitListeners?: ReadonlyArray<EventListener<unknown, R>>;
}

/** Scoped to a single root dispatch so concurrent dispatches cannot interleave. */
interface DispatchState<R> {
	readonly correlationId: string;
	readonly events: Array<unknown>;
	readonly postCommit: Array<Effect.Effect<void, never, R>>;
}

export interface BatchCommandBusConfig<Command extends Tagged, Error, R> {
	readonly workflows: WorkflowRegistry<Command, Error, R>;
	readonly statementHandlers?: ReadonlyArray<AnyStatementEventHandlerDef<R>>;
	readonly checkpointStatement?: (
		events: ReadonlyArray<unknown>,
	) => BatchStatement | ReadonlyArray<BatchStatement>;
	readonly postCommitListeners?: ReadonlyArray<EventListener<unknown, R>>;
	readonly db?: SqliteAsyncDatabase;
}

export function makeBatchCommandBusLayer<Command extends Tagged, Error, R>(
	config: BatchCommandBusConfig<Command, Error, R>,
	busIdentifier = "CommandBus",
): Layer.Layer<CommandBus<Command, Error>, never, R> {
	return Layer.effect(
		CommandBus<Command, Error>(busIdentifier),
		Effect.gen(function* () {
			const context = yield* Effect.context<R>();
			const db =
				config.db ??
				(yield* Effect.service(SqliteAsyncDatabase).pipe(
					Effect.provide(context),
				));
			const workflows = config.workflows as unknown as Record<
				string,
				AnyWorkflowDef<Command, Command, Error, R>
			>;
			const handlers = new Map<string, AnyStatementEventHandlerDef<R>[]>();
			for (const handler of config.statementHandlers ?? []) {
				const existing = handlers.get(handler.eventTag);
				if (existing) existing.push(handler);
				else handlers.set(handler.eventTag, [handler]);
			}

			const repositoryOf = (
				workflow: AnyWorkflowDef<Command, Command, Error, R>,
			): Effect.Effect<AsyncSQLiteRepository<string, unknown, Tagged>> =>
				Effect.service(workflow.model.repositoryService).pipe(
					Effect.provide(context),
				) as Effect.Effect<AsyncSQLiteRepository<string, unknown, Tagged>>;

			const dispatch = (
				root: Command,
			): Effect.Effect<string, BusError<Error>> =>
				Effect.gen(function* () {
					const correlationId = crypto.randomUUID();
					const allEvents: unknown[] = [];
					const statements: BatchStatement[] = [];
					const postCommit: Array<Effect.Effect<void, never, R>> = [];
					let eventCount = 0;
					let rootId = "";

					const run = (
						command: Command,
						isRoot: boolean,
					): Effect.Effect<void, BusError<Error>> => {
						const workflow = workflows[command._tag];
						if (!workflow) {
							return Effect.fail(
								new WorkflowInternalError(
									`No workflow registered for command tag: ${command._tag}`,
								),
							);
						}
						return Effect.asVoid(
							Effect.gen(function* () {
								const output = yield* workflow
									.runner(command)
									.pipe(Effect.provide(context));
								if (isRoot) rootId = output.aggregate.id as string;
								if (output.events.length) {
									const repo = yield* repositoryOf(workflow);
									const saved = repo.saveStatements(
										output.aggregate.id,
										output.aggregate.version,
										output.events,
										{
											correlationId,
											causationId: command._tag,
											actor: null,
										},
									);
									if (Result.isFailure(saved))
										return yield* Effect.fail(saved.failure);
									statements.push(...saved.success);
									eventCount += saved.success.length;
									allEvents.push(...output.events);
									for (const event of output.events) {
										for (const handler of handlers.get(
											(event as Tagged)._tag,
										) ?? []) {
											const result = yield* handler
												.handler(event)
												.pipe(Effect.provide(context));
											if ("statements" in result) {
												statements.push(...result.statements);
												if (result.postCommit) {
													postCommit.push(
														Effect.suspend(result.postCommit).pipe(
															Effect.catchCause((cause) =>
																Effect.logError(
																	"Error in post-commit action",
																	cause,
																),
															),
														),
													);
												}
											} else {
												statements.push(...result);
											}
										}
									}
								}
								if (output.postCommitEffects) {
									postCommit.push(...output.postCommitEffects);
								}
								for (const next of output.nextCommands ?? []) {
									yield* run(next, false);
								}
							}),
						);
					};

					yield* run(root, true);

					if (allEvents.length && config.checkpointStatement) {
						const checkpoint = config.checkpointStatement(allEvents);
						statements.push(
							...(Array.isArray(checkpoint) ? checkpoint : [checkpoint]),
						);
					}

					if (statements.length) {
						const results = yield* Effect.tryPromise({
							try: () => db.batch(statements),
							catch: (err): DataError =>
								uniqueConstraintOf(err) !== undefined
									? concurrencyConflict(rootId, 0, err)
									: storageError("Batch execution failed", err),
						});
						if (
							results
								.slice(0, eventCount)
								.some((result) => result.affectedRows === 0)
						) {
							return yield* Effect.fail(
								concurrencyConflict(
									rootId,
									0,
									new Error("Expected version guard affected 0 rows"),
								),
							);
						}
					}

					if (allEvents.length) {
						for (const listener of config.postCommitListeners ?? []) {
							yield* listener(allEvents).pipe(
								Effect.provide(context),
								Effect.catchCause((cause) =>
									Effect.logError("Error in post-commit listener", cause),
								),
							);
						}
					}

					for (const effect of postCommit) {
						yield* effect.pipe(Effect.provide(context));
					}

					return rootId;
				});

			return { dispatch };
		}),
	) as unknown as Layer.Layer<CommandBus<Command, Error>, never, R>;
}

export function makeCommandBusLayer<Command extends Tagged, Error, R>(
	config: CommandBusConfig<Command, Error, R>,
	busIdentifier = "CommandBus",
): Layer.Layer<CommandBus<Command, Error>, never, R> {
	return Layer.effect(
		CommandBus<Command, Error>(busIdentifier),
		Effect.gen(function* () {
			const context = yield* Effect.context<R>();

			const workflows = config.workflows as unknown as Record<
				string,
				AnyWorkflowDef<Command, Command, Error, R> | undefined
			>;

			// The registry types repositories as `any`; recovering a concrete
			// signature here keeps the rest of the bus honestly typed.
			const repositoryOf = (
				workflow: AnyWorkflowDef<Command, Command, Error, R>,
			): Effect.Effect<Repository<unknown, unknown, unknown>> =>
				Effect.service(workflow.model.repositoryService).pipe(
					Effect.provide(context),
				) as Effect.Effect<Repository<unknown, unknown, unknown>>;

			const handlersByTag = new Map<string, Array<AnyEventHandlerDef<R>>>();
			for (const handler of config.eventHandlers ?? []) {
				const existing = handlersByTag.get(handler.eventTag);
				if (existing) {
					existing.push(handler);
				} else {
					handlersByTag.set(handler.eventTag, [handler]);
				}
			}

			const noWorkflow = (tag: string) =>
				new WorkflowInternalError(
					`No workflow registered for command tag: ${tag}`,
				);

			const dispatch = (
				command: Command,
				state: DispatchState<R>,
			): Effect.Effect<string, BusError<Error>> => {
				const workflow = workflows[command._tag];
				if (!workflow) return Effect.fail(noWorkflow(command._tag));

				return Effect.gen(function* () {
					const output = yield* workflow
						.runner(command)
						.pipe(Effect.provide(context));

					const repo = yield* repositoryOf(workflow);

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
					);

					if (output.events.length > 0) {
						state.events.push(...output.events);

						for (const listener of config.transactionalListeners ?? []) {
							yield* listener(output.events).pipe(Effect.provide(context));
						}

						for (const event of output.events) {
							const tag = (event as Tagged)._tag;
							for (const handlerDef of handlersByTag.get(tag) ?? []) {
								const result = yield* handlerDef
									.handler(event)
									.pipe(Effect.provide(context));
								if (typeof result === "function") {
									state.postCommit.push(
										Effect.suspend(result).pipe(
											Effect.catchCause((cause) =>
												Effect.logError("Error in post-commit action", cause),
											),
										),
									);
								}
							}
						}
					}

					for (const nextCommand of output.nextCommands ?? []) {
						yield* dispatch(nextCommand, state);
					}

					if (output.postCommitEffects) {
						state.postCommit.push(...output.postCommitEffects);
					}

					return output.aggregate.id as string;
				});
			};

			const dispatchInTransaction = (
				command: Command,
			): Effect.Effect<string, BusError<Error>> =>
				Effect.gen(function* () {
					const workflow = workflows[command._tag];
					if (!workflow) return yield* Effect.fail(noWorkflow(command._tag));

					const repo = yield* repositoryOf(workflow);

					const state: DispatchState<R> = {
						correlationId: crypto.randomUUID(),
						events: [],
						postCommit: [],
					};

					// The driver holds the transaction open only for the synchronous
					// duration of this thunk, hence `runSync`. `Effect.result` keeps the
					// typed failure intact so a domain error rolls back without becoming
					// a defect.
					const rootId = yield* Effect.fromResult(
						repo.transaction(() =>
							Effect.runSync(Effect.result(dispatch(command, state))),
						) as Result.Result<string, BusError<Error>>,
					);

					if (state.events.length > 0) {
						for (const listener of config.postCommitListeners ?? []) {
							yield* listener(state.events).pipe(
								Effect.provide(context),
								Effect.catchCause((cause) =>
									Effect.logError("Error in post-commit listener", cause),
								),
							);
						}
					}

					for (const effect of state.postCommit) {
						yield* effect.pipe(Effect.provide(context));
					}

					return rootId;
				});

			return { dispatch: dispatchInTransaction };
		}),
	);
}
