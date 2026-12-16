import {
	AllowRestricted,
	type AnyWorkflowDef,
	type BatchStatement,
	type BusError,
	CommandBus,
	type DataError,
	type DispatchOptions,
	dispatchWithoutActorMessage,
	type EventContext,
	type EventHandlerDef,
	type EventListener,
	MetricAttributes,
	Metrics,
	PrivacySettings,
	type Repository,
	SpanAttributes,
	Spans,
	type StatementEventHandlerDef,
	type Tagged,
	WorkflowInternalError,
	type WorkflowRegistry,
	aggregateIdFormatterOf,
	aggregateSpanAttributes,
	concurrencyConflict,
	count,
	countAppended,
	isAppendConditionFailed,
	isConcurrencyConflict,
	isDecisionWorkflowDef,
	makeEventMetadata,
	readingAs,
	storageError,
	storedContext,
	tally,
	type DecisionWorkflowDef,
	type TaggedEventStore,
} from "@lemol/framework/core";
import {
	type AsyncSQLiteRepository,
	SqliteAsyncDatabase,
	SqliteDatabase,
	runSqliteImmediateTransaction,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import { Context, Effect, Layer, Option, Result, Tracer } from "effect";

// The bus contract lives in core so every bus shares it; it stays exported
// from here because this is where its first consumers found it.
export {
	type BusError,
	CommandBus,
	type DispatchOptions,
	type EventListener,
	type WorkflowRegistry,
} from "@lemol/framework/core";

type AnyEventHandlerDef<R> = EventHandlerDef<any, R>;

type AnyStatementEventHandlerDef<R> = StatementEventHandlerDef<any, R>;

/**
 * Refuses a dispatch without an actor where the preset in force requires
 * one: every dispatch names its actor (HIPAA 45 CFR 164.312(b)).
 */
const checkDispatchActor = (options?: DispatchOptions) =>
	Effect.flatMap(Effect.serviceOption(PrivacySettings), (preset) => {
		if (
			Option.isSome(preset) &&
			preset.value.requiresActor() &&
			(options?.actor === undefined || options.actor === "")
		) {
			return Effect.fail(
				new WorkflowInternalError(
					dispatchWithoutActorMessage(preset.value.preset),
				),
			);
		}

		return Effect.void;
	});

/**
 * Fails the dispatch where the preset's sealed log, or its recorded reads,
 * have nowhere to go. It runs at dispatch — not at layer build — so a sealer
 * or an access log built beside the bus, in any order, has marked its
 * database by the time the graph is built and the first command runs. Wire
 * the sealer and the access log under the same `layerPrivacy` as the bus;
 * a graph with no command bus is never checked — call `checkSealed` (from
 * `PrivacySettings`) where one is required.
 */
const checkSealedLog = Effect.flatMap(
	Effect.serviceOption(PrivacySettings),
	(preset) =>
		Option.isSome(preset) ? preset.value.checkSealed() : Effect.void,
);

export interface CommandBusConfig<Command extends Tagged, Error, R> {
	readonly workflows: WorkflowRegistry<Command, Error, R>;
	readonly eventHandlers?: ReadonlyArray<AnyEventHandlerDef<R>>;
	readonly transactionalListeners?: ReadonlyArray<EventListener<unknown, R>>;
	readonly postCommitListeners?: ReadonlyArray<EventListener<unknown, R>>;
	/**
	 * Command tags permitted to append events holding a restricted subject's
	 * declared data (GDPR Art. 18(2)). Checked per command, including cascaded
	 * commands.
	 */
	readonly allowWhenRestricted?: ReadonlyArray<Command["_tag"]> | undefined;
}

/** Scoped to a single root dispatch so concurrent dispatches cannot interleave. */
interface DispatchState<R> {
	readonly correlationId: string;
	readonly actor: string | null;
	/**
	 * What every event of the dispatch stores as its context: read once, as
	 * the dispatch starts, so a caller changing its object cannot reach it.
	 */
	readonly context: EventContext | undefined;
	readonly events: Array<unknown>;
	/** Events written, by aggregate type, to count once they commit. */
	readonly appended: Map<string, number>;
	readonly postCommit: Array<Effect.Effect<void, never, R>>;
}

/** Counts a dispatch that lost a race, and passes its failure on. */
const countConflicts = <A, E, R>(
	command: string,
	dispatch: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
	dispatch.pipe(
		Effect.tapError((error) =>
			isConcurrencyConflict(error as DataError) === true ||
			isAppendConditionFailed(error) === true
				? count(Metrics.dispatchConflicts, MetricAttributes.command, command)
				: Effect.void,
		),
		Effect.withSpan(Spans.dispatch, {
			attributes: { [SpanAttributes.command]: command },
		}),
	);

/** An event handler's result, in a span of its own. */
const handling = <A, E, R>(
	event: unknown,
	handler: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
	Effect.withSpan(handler, Spans.handle, {
		attributes: { [SpanAttributes.eventType]: (event as Tagged)._tag },
	});

export interface BatchCommandBusConfig<Command extends Tagged, Error, R> {
	readonly workflows: WorkflowRegistry<Command, Error, R>;
	readonly statementHandlers?: ReadonlyArray<AnyStatementEventHandlerDef<R>>;
	readonly checkpointStatement?: (
		events: ReadonlyArray<unknown>,
	) => BatchStatement | ReadonlyArray<BatchStatement>;
	readonly postCommitListeners?: ReadonlyArray<EventListener<unknown, R>>;
	readonly db?: SqliteAsyncDatabase;
	/**
	 * Command tags permitted to append events holding a restricted subject's
	 * declared data (GDPR Art. 18(2)). Checked per command, including cascaded
	 * commands.
	 */
	readonly allowWhenRestricted?: ReadonlyArray<Command["_tag"]> | undefined;
}

export function makeBatchCommandBusLayer<Command extends Tagged, Error, R>(
	config: BatchCommandBusConfig<Command, Error, R>,
	busIdentifier = "CommandBus",
): Layer.Layer<CommandBus<Command, Error>, never, R> {
	return Layer.effect(
		CommandBus<Command, Error>(busIdentifier),
		Effect.gen(function* () {
			// Without the span the layer was built in: what runs here belongs to
			// the dispatch's span instead.
			const context = Context.omit(Tracer.ParentSpan)(
				yield* Effect.context<R>(),
			) as Context.Context<R>;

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
				workflow: Exclude<
					AnyWorkflowDef<Command, Command, Error, R>,
					DecisionWorkflowDef<any, any, any, any, any, any>
				>,
			): Effect.Effect<AsyncSQLiteRepository<string, unknown, Tagged>> =>
				Effect.service(workflow.model.repositoryService).pipe(
					Effect.provide(context),
				) as Effect.Effect<AsyncSQLiteRepository<string, unknown, Tagged>>;

			const allowedWhenRestricted = new Set<string>(
				config.allowWhenRestricted ?? [],
			);

			const dispatch = (
				root: Command,
				options?: DispatchOptions,
			): Effect.Effect<string, BusError<Error>> =>
				Effect.gen(function* () {
					yield* checkSealedLog.pipe(Effect.provide(context));
					yield* checkDispatchActor(options);

					const correlationId = options?.correlationId ?? crypto.randomUUID();
					const actor = options?.actor ?? null;
					// Read once: every event of the batch stores this one.
					const eventContext = storedContext(options?.context);
					const allEvents: unknown[] = [];
					const statements: BatchStatement[] = [];
					// Where each event's insert is: the statements between are a
					// transform's, a handler's or the checkpoint's, which may
					// change nothing.
					const inserts: number[] = [];
					const rechecks: Array<() => Effect.Effect<void, DataError>> = [];
					const postCommit: Array<Effect.Effect<void, never, R>> = [];
					const appended = new Map<string, number>();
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

						// A read cannot be part of a batch, so a decision's
						// query and its append cannot commit together here.
						if (isDecisionWorkflowDef(workflow)) {
							return Effect.fail(
								new WorkflowInternalError(
									`Decision workflows read before they write, which a batch cannot hold atomically: dispatch ${command._tag} through makeCommandBusLayer or makePgCommandBusLayer instead`,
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

									// Suspended, so the span times the work.
									const formatId = aggregateIdFormatterOf(repo);

									const saved = yield* Effect.provideService(
										Effect.suspend(() =>
											repo.appendStatements(
												output.aggregate.id,
												output.aggregate.version,
												output.events,
												makeEventMetadata({
													correlationId,
													causationId:
														(isRoot ? options?.causationId : undefined) ??
														command._tag,
													actor,
													context: eventContext,
												}),
											),
										),
										AllowRestricted,
										allowedWhenRestricted.has(command._tag),
									).pipe(
										Effect.withSpan(Spans.append, {
											attributes: aggregateSpanAttributes(
												formatId,
												String(output.aggregate.id),
												{
													[SpanAttributes.aggregateType]: repo.aggregateType,
													[SpanAttributes.aggregateVersion]:
														output.aggregate.version,
													[SpanAttributes.eventCount]: output.events.length,
												},
											),
										}),
									);

									inserts.push(
										...saved.inserts.map((index) => statements.length + index),
									);
									rechecks.push(...saved.rechecks);
									statements.push(...saved.statements);
									allEvents.push(...output.events);
									tally(appended, repo.aggregateType, output.events.length);

									for (const event of output.events) {
										for (const handler of handlers.get(
											(event as Tagged)._tag,
										) ?? []) {
											const result = yield* handling(
												event,
												handler.handler(event).pipe(Effect.provide(context)),
											);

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

					yield* Effect.annotateCurrentSpan(
						SpanAttributes.correlationId,
						correlationId,
					);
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
						}).pipe(
							Effect.withSpan(Spans.commit, {
								attributes: {
									[SpanAttributes.statementCount]: statements.length,
								},
							}),
							// A transform's guard — kept-apart values carry one
							// per subject — fails the batch when a change that
							// landed first explains it. Each recheck says
							// whether it does, and the first answer stands.
							Effect.catch((failure) =>
								Effect.gen(function* () {
									for (const recheck of rechecks) {
										const translated = yield* recheck().pipe(
											Effect.match({
												onFailure: (error) => error,
												onSuccess: () => undefined,
											}),
										);

										if (translated !== undefined) {
											return yield* Effect.fail(translated);
										}
									}

									return yield* Effect.fail(failure);
								}),
							),
						);

						if (inserts.some((index) => results[index]?.affectedRows === 0)) {
							return yield* Effect.fail(
								concurrencyConflict(
									rootId,
									0,
									new Error("Expected version guard affected 0 rows"),
								),
							);
						}
					}

					yield* Effect.annotateCurrentSpan(
						SpanAttributes.eventCount,
						allEvents.length,
					);
					yield* countAppended(appended);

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
				}).pipe(
					// Its events are its record: its reads are not recorded as reads.
					readingAs("dispatch"),
					(dispatched) => countConflicts(root._tag, dispatched),
				);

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
			// Without the span the layer was built in: what runs here belongs to
			// the dispatch's span instead.
			const context = Context.omit(Tracer.ParentSpan)(
				yield* Effect.context<R>(),
			) as Context.Context<R>;

			const workflows = config.workflows as unknown as Record<
				string,
				AnyWorkflowDef<Command, Command, Error, R> | undefined
			>;

			// The registry types repositories as `any`; recovering a concrete
			// signature here keeps the rest of the bus honestly typed.
			const repositoryOf = (
				workflow: Exclude<
					AnyWorkflowDef<Command, Command, Error, R>,
					DecisionWorkflowDef<any, any, any, any, any, any>
				>,
			): Effect.Effect<Repository<unknown, unknown, unknown>> =>
				Effect.service(workflow.model.repositoryService).pipe(
					Effect.provide(context),
				) as Effect.Effect<Repository<unknown, unknown, unknown>>;

			// The registry types stores as `any`; recovering a concrete
			// signature here keeps the rest of the bus honestly typed.
			const storeOf = (
				workflow: DecisionWorkflowDef<any, any, Error, Command, any, R>,
			): Effect.Effect<TaggedEventStore<unknown, unknown>> =>
				Effect.service(workflow.storeService as Context.Service<any, any>).pipe(
					Effect.provide(context),
				) as Effect.Effect<TaggedEventStore<unknown, unknown>>;

			const allowedWhenRestricted = new Set<string>(
				config.allowWhenRestricted ?? [],
			);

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

			/**
			 * Runs a decision workflow: folds its state from the query, asks
			 * `choose` what to append, and appends it on the condition of the
			 * same query — as a savepoint of this transaction, atomic with its
			 * listeners and handlers. Nothing is written when `choose` answers
			 * with no events, and the dispatch then resolves to an empty
			 * string; otherwise it resolves to the first stored event's id.
			 *
			 * The bus holds the write lock from the transaction's start, so no
			 * concurrent dispatch commits between the query and the append.
			 */
			const dispatchDecision = (
				workflow: DecisionWorkflowDef<any, any, Error, Command, any, R>,
				command: Command,
				state: DispatchState<R>,
				causationId: string = command._tag,
			): Effect.Effect<string, BusError<Error>> =>
				Effect.gen(function* () {
					const store = yield* storeOf(workflow);

					const decision =
						typeof workflow.decision === "function"
							? workflow.decision(command)
							: workflow.decision;

					const { events, position } = yield* store.query(decision.query);

					const folded = events.reduce(
						(current, { event }) => decision.evolve(current, event),
						decision.initial,
					);

					const tagged = yield* workflow
						.choose(folded, command)
						.pipe(Effect.provide(context));

					if (tagged.length === 0) return "";

					const aggregateType = store.aggregateType ?? "unknown";

					// Suspended, so the span times the write.
					const appended = yield* Effect.suspend(() =>
						store.appendIf(
							tagged,
							{ failIfEventsMatch: decision.query, after: position },
							makeEventMetadata({
								correlationId: state.correlationId,
								causationId,
								actor: state.actor,
								context: state.context,
							}),
						),
					).pipe(
						Effect.withSpan(Spans.append, {
							attributes: {
								[SpanAttributes.aggregateType]: aggregateType,
								[SpanAttributes.eventCount]: tagged.length,
							},
						}),
					);

					if (appended.length === 0) return "";

					const domain = tagged.map((item) => item.event);

					state.events.push(...domain);
					tally(state.appended, aggregateType, domain.length);

					for (const listener of config.transactionalListeners ?? []) {
						yield* listener(domain).pipe(Effect.provide(context));
					}

					for (const event of domain) {
						const tag = (event as Tagged)._tag;

						for (const handlerDef of handlersByTag.get(tag) ?? []) {
							const result = yield* handling(
								event,
								handlerDef.handler(event).pipe(Effect.provide(context)),
							);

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

					return appended[0]?.stored.eventId ?? "";
				});

			const dispatch = (
				command: Command,
				state: DispatchState<R>,
				causationId: string = command._tag,
			): Effect.Effect<string, BusError<Error>> => {
				const workflow = workflows[command._tag];

				if (!workflow) return Effect.fail(noWorkflow(command._tag));

				if (isDecisionWorkflowDef(workflow)) {
					return Effect.fail(
						new WorkflowInternalError(
							"A SQLite decision must be the root dispatch so its write lock is acquired before the query",
						),
					);
				}

				return Effect.gen(function* () {
					const output = yield* workflow
						.runner(command)
						.pipe(Effect.provide(context));

					const repo = yield* repositoryOf(workflow);
					const aggregateType = repo.aggregateType ?? "unknown";

					// Suspended, so the span times the write.
					const formatId = aggregateIdFormatterOf(repo);

					yield* Effect.provideService(
						Effect.suspend(() =>
							Effect.fromResult(
								repo.save(
									output.aggregate.id,
									output.aggregate.version,
									output.events,
									makeEventMetadata({
										correlationId: state.correlationId,
										causationId,
										actor: state.actor,
										context: state.context,
									}),
								),
							),
						),
						AllowRestricted,
						allowedWhenRestricted.has(command._tag),
					).pipe(
						Effect.withSpan(Spans.append, {
							attributes: aggregateSpanAttributes(
								formatId,
								String(output.aggregate.id),
								{
									[SpanAttributes.aggregateType]: aggregateType,
									[SpanAttributes.aggregateVersion]: output.aggregate.version,
									[SpanAttributes.eventCount]: output.events.length,
								},
							),
						}),
					);

					if (output.events.length > 0) {
						state.events.push(...output.events);
						tally(state.appended, aggregateType, output.events.length);

						for (const listener of config.transactionalListeners ?? []) {
							yield* listener(output.events).pipe(Effect.provide(context));
						}

						for (const event of output.events) {
							const tag = (event as Tagged)._tag;

							for (const handlerDef of handlersByTag.get(tag) ?? []) {
								const result = yield* handling(
									event,
									handlerDef.handler(event).pipe(Effect.provide(context)),
								);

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

			/** Runs post-commit work once the dispatch's transaction is durable. */
			const afterCommit = (state: DispatchState<R>): Effect.Effect<void> =>
				Effect.gen(function* () {
					yield* Effect.annotateCurrentSpan(
						SpanAttributes.eventCount,
						state.events.length,
					);
					yield* countAppended(state.appended);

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
				});

			const dispatchInTransaction = (
				command: Command,
				options?: DispatchOptions,
			): Effect.Effect<string, BusError<Error>> =>
				Effect.gen(function* () {
					yield* checkSealedLog.pipe(Effect.provide(context));
					yield* checkDispatchActor(options);

					const workflow = workflows[command._tag];

					if (!workflow) return yield* Effect.fail(noWorkflow(command._tag));

					const state: DispatchState<R> = {
						correlationId: options?.correlationId ?? crypto.randomUUID(),
						actor: options?.actor ?? null,
						context: storedContext(options?.context),
						events: [],
						appended: new Map(),
						postCommit: [],
					};

					yield* Effect.annotateCurrentSpan(
						SpanAttributes.correlationId,
						state.correlationId,
					);

					// The fiber's own context: its tracer, its current span and its
					// metrics, which a bare `runSync` would leave behind.
					const fiber = yield* Effect.context<never>();

					// The driver holds the transaction open only for the synchronous
					// duration of this thunk, hence `runSync`. `Effect.result` keeps the
					// typed failure intact so a domain error rolls back without becoming
					// a defect.
					if (isDecisionWorkflowDef(workflow)) {
						// The write lock from the start, so the query reads fresh
						// state and no concurrent dispatch commits before the
						// append. Inside a caller's transaction this is refused,
						// as the lock is the outer one's to take.
						const store = yield* storeOf(workflow);
						const db = yield* Effect.serviceOption(SqliteDatabase).pipe(
							Effect.provide(context),
						);

						if (db._tag === "None" || store.transactionBinding !== db.value) {
							return yield* Effect.fail(
								new WorkflowInternalError(
									"Decision store must be bound to a synchronous SQLite database",
								),
							);
						}

						const rootId = yield* Effect.fromResult(
							runSqliteImmediateTransaction(db.value, () =>
								Effect.runSyncWith(fiber)(
									Effect.result(
										Effect.provideService(
											dispatchDecision(
												workflow,
												command,
												state,
												options?.causationId,
											),
											AllowRestricted,
											allowedWhenRestricted.has(command._tag),
										),
									),
								),
							) as Result.Result<string, BusError<Error>>,
						);

						yield* afterCommit(state);

						return rootId;
					}

					const repo = yield* repositoryOf(workflow);

					const rootId = yield* Effect.fromResult(
						repo.transaction(() =>
							Effect.runSyncWith(fiber)(
								Effect.result(dispatch(command, state, options?.causationId)),
							),
						) as Result.Result<string, BusError<Error>>,
					);

					yield* afterCommit(state);

					return rootId;
				}).pipe(
					// Its events are its record: its reads are not recorded as reads.
					readingAs("dispatch"),
					(dispatched) => countConflicts(command._tag, dispatched),
				);

			return { dispatch: dispatchInTransaction };
		}),
	);
}
