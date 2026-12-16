import {
	AllowRestricted,
	type AnyWorkflowDef,
	type BusError,
	type CommandBus,
	type DataError,
	type DispatchOptions,
	dispatchWithoutActorMessage,
	type EventContext,
	type EventHandlerDef,
	type EventListener,
	type EventMetadata,
	MetricAttributes,
	Metrics,
	PrivacySettings,
	type Projection,
	SpanAttributes,
	Spans,
	type StoredEvent,
	type Tagged,
	WorkflowInternalError,
	type WorkflowRegistry,
	prepareProjection,
	count,
	countAppended,
	isAppendConditionFailed,
	isConcurrencyConflict,
	isDecisionWorkflowDef,
	makeEventMetadata,
	projectionVersionName,
	readingAs,
	storedContext,
	storageError,
	tally,
	type DecisionWorkflowDef,
	type TaggedEventStore,
	aggregateIdFormatterOf,
	projectionUnderPrivacy,
} from "@lemol/framework/core";
import {
	installSchema,
	makePgProjectionVersions,
	quoteIdentifier,
	toDataError,
	transactional,
} from "@lemol/framework/eventstore-pg";
import { Context, Effect, Layer, Option, type Schedule, Tracer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { type SqlError, isSqlError } from "effect/sql/SqlError";

export const DEFAULT_IDEMPOTENCY_TABLE = "command_idempotency";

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

/** A string as a SQL literal, for DDL that takes no parameters. */
const quoteLiteral = (value: string): string =>
	`'${value.replaceAll("'", "''")}'`;

/**
 * One row per idempotency key, written in the transaction of the dispatch it
 * guards, and an index by age for the pruner.
 *
 * The index came after 0.3.0, and a table created by it gains it here.
 * `CREATE INDEX IF NOT EXISTS` takes its lock on the table before it looks
 * for the index, waiting for every dispatch in flight and holding up every
 * one behind it; so the catalog is asked first, about the table the name
 * resolves to, and the index built only when that table has no valid,
 * unconditional B-tree index leading with `created_at` — whatever it is
 * called. One left invalid by a failed concurrent build does not count.
 * Postgres names the new one, `<table>_created_at_idx` when that is free,
 * so a long table name or a name already taken never makes it skip.
 */
export function makePgIdempotencyTableSql(
	tableName = DEFAULT_IDEMPOTENCY_TABLE,
): ReadonlyArray<string> {
	const table = quoteIdentifier(tableName);

	const body = `BEGIN
    IF NOT EXISTS (
      SELECT 1 FROM pg_index i
      JOIN pg_class c ON c.oid = i.indexrelid
      JOIN pg_am am ON am.oid = c.relam
      JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
      WHERE i.indrelid = ${quoteLiteral(table)}::regclass
        AND a.attname = 'created_at'
        AND am.amname = 'btree'
        AND i.indisvalid AND i.indisready AND i.indpred IS NULL
    ) THEN
      CREATE INDEX ON ${table} (created_at);
    END IF;
  END`;

	return [
		`CREATE TABLE IF NOT EXISTS ${table} (
    key TEXT PRIMARY KEY,
    result TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
  )`,
		`DO ${quoteLiteral(body)}`,
	];
}

export const installPgCommandBus = (
	options: { readonly idempotencyTable?: string | undefined } = {},
): Effect.Effect<void, DataError, SqlClient> =>
	installSchema(makePgIdempotencyTableSql(options.idempotencyTable));

export interface PgDispatchOptions extends DispatchOptions {
	/**
	 * Makes the dispatch happen at most once. The key is claimed in the same
	 * transaction as the events, so a repeat — a redelivered message, a retried
	 * request — changes nothing and resolves to what the first dispatch did.
	 */
	readonly idempotencyKey?: string | undefined;
}

/** `CommandBus`, as this module provides it: with idempotent dispatch. */
export type PgCommandBus<Command, Error = never> = CommandBus<
	Command,
	Error,
	PgDispatchOptions
>;

/**
 * The same service the core `CommandBus` tag names, typed with the options
 * this bus adds. Code that only needs to dispatch keeps using the core tag.
 */
export const PgCommandBus = <Command, Error = never>(
	identifier = "CommandBus",
) => Context.Service<PgCommandBus<Command, Error>>(identifier);

type AnyEventHandlerDef<R> = EventHandlerDef<any, R>;

export interface PgCommandBusConfig<Command extends Tagged, Error, R> {
	readonly workflows: WorkflowRegistry<Command, Error, R>;
	/**
	 * Read models kept in the transaction that stores the events, so a reader
	 * never sees one without the other.
	 *
	 * A version after the first is skipped until it has gone live: its
	 * projector builds it from the log, and `goLive` hands it over. Until then
	 * each dispatch takes the version's lock shared, before it writes, so the
	 * handover waits for the dispatches that skipped it and every dispatch
	 * after it applies it.
	 */
	readonly projections?:
		| ReadonlyArray<Projection<DataError | SqlError, R | SqlClient>>
		| undefined;
	/** Run in the transaction, after the event they react to is stored. */
	readonly eventHandlers?: ReadonlyArray<AnyEventHandlerDef<R>> | undefined;
	readonly transactionalListeners?:
		| ReadonlyArray<EventListener<unknown, R>>
		| undefined;
	readonly postCommitListeners?:
		| ReadonlyArray<EventListener<unknown, R>>
		| undefined;
	/**
	 * How to retry a dispatch that lost the race: for an aggregate's next
	 * version, or for a decision, whose append fails with
	 * `AppendConditionFailed` when an event it depended on lands first. Each
	 * attempt is a new transaction that reads afresh. Off unless given: only
	 * the application knows whether its commands are safe to re-decide.
	 *
	 * A dispatch made inside a transaction — from a subscription's handler, say
	 * — joins it and is not retried: that transaction as a whole has to be.
	 * Its post-commit listeners then run when the dispatch returns, which is
	 * before the outer commit; to act on events once they are final, enqueue a
	 * command or follow the log instead.
	 */
	readonly conflictRetry?: Schedule.Schedule<unknown> | undefined;
	readonly idempotencyTable?: string | undefined;
	readonly projectionVersionsTable?: string | undefined;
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
	/** Versions this dispatch leaves to their projectors, by version name. */
	readonly skipping: Set<string>;
}

interface WritableRepository {
	readonly aggregateType?: string | undefined;
	readonly append?: (
		id: unknown,
		expectedVersion: number,
		events: ReadonlyArray<unknown>,
		metadata: EventMetadata,
	) => Effect.Effect<ReadonlyArray<StoredEvent>, DataError>;
	readonly save: (
		id: unknown,
		expectedVersion: number,
		events: ReadonlyArray<unknown>,
		metadata: EventMetadata,
	) => Effect.Effect<void, DataError>;
}

/**
 * A command bus over Postgres. One dispatch — the command, every command it
 * cascades into, the events, the inline projections and handlers — is one
 * database transaction; post-commit work runs once that transaction is durable.
 *
 * Nothing here is held in the process, so any number of instances can run it
 * against one database: the stream's version constraint settles their races.
 */
export function makePgCommandBusLayer<Command extends Tagged, Error, R>(
	config: PgCommandBusConfig<Command, Error, R>,
	busIdentifier = "CommandBus",
): Layer.Layer<PgCommandBus<Command, Error>, DataError, R | SqlClient> {
	return Layer.effect(
		PgCommandBus<Command, Error>(busIdentifier),
		Effect.gen(function* () {
			// Without the span the layer was built in: what runs here belongs to
			// the dispatch's span instead.
			const context = Context.omit(Tracer.ParentSpan)(
				yield* Effect.context<R>(),
			) as Context.Context<R>;

			const client = yield* SqlClient;
			const sql = client.withoutTransforms();

			const idempotency = sql(
				config.idempotencyTable ?? DEFAULT_IDEMPOTENCY_TABLE,
			);

			const projections = yield* Effect.forEach(
				config.projections ?? [],
				(defined) => {
					const name = defined.name;
					const version = defined.version;

					return Effect.flatMap(
						Effect.try({
							try: () => projectionVersionName(name, version),
							catch: (error) =>
								storageError(
									`Invalid version ${version} for projection ${name}`,
									error,
								),
						}),
						(place) =>
							// Each inline projection is held to the preset in force, if
							// any: a source it protects is read through its protection.
							Effect.map(
								projectionUnderPrivacy(defined, {
									place,
									face: "effect",
									aggregateIds: aggregateIdFormatterOf(client),
								}),
								({ projection }) => ({
									projection,
									version: place,
									handedOver: (version ?? 1) > 1,
								}),
							),
					);
				},
			);

			const versions = yield* makePgProjectionVersions(
				config.projectionVersionsTable,
			);

			/**
			 * Versions this process has seen go live. Going live is for good, so
			 * these are never asked about again.
			 */
			const live = new Set<string>();

			/**
			 * Adds the versions still being built to `skipping`, each locked
			 * shared for the rest of the dispatch's transaction. Asked before
			 * anything is written.
			 */
			const admit = Effect.fnUntraced(function* (
				skipping: Set<string>,
			): Effect.fn.Return<void, DataError> {
				for (const { version, handedOver } of projections) {
					if (!handedOver || live.has(version)) continue;

					if (yield* versions.admit(version)) {
						live.add(version);
					} else {
						skipping.add(version);
					}
				}
			});

			const workflows = config.workflows as unknown as Record<
				string,
				AnyWorkflowDef<Command, Command, Error, R> | undefined
			>;

			const handlersByTag = new Map<string, Array<AnyEventHandlerDef<R>>>();

			for (const handler of config.eventHandlers ?? []) {
				const existing = handlersByTag.get(handler.eventTag);

				if (existing) {
					existing.push(handler);
				} else {
					handlersByTag.set(handler.eventTag, [handler]);
				}
			}

			const repositoryOf = (
				workflow: Exclude<
					AnyWorkflowDef<Command, Command, Error, R>,
					DecisionWorkflowDef<any, any, any, any, any, any>
				>,
			): Effect.Effect<WritableRepository> =>
				Effect.service(workflow.model.repositoryService).pipe(
					Effect.provide(context),
				) as Effect.Effect<WritableRepository>;

			// The registry types stores as `any`; recovering a concrete
			// signature here keeps the rest of the bus honestly typed.
			const storeOf = (
				workflow: DecisionWorkflowDef<any, any, Error, Command, any, R>,
			): Effect.Effect<TaggedEventStore<unknown, unknown>> =>
				Effect.service(workflow.storeService as Context.Service<any, any>).pipe(
					Effect.provide(context),
				) as Effect.Effect<TaggedEventStore<unknown, unknown>>;

			const project = Effect.fnUntraced(function* (
				stored: ReadonlyArray<StoredEvent>,
				skipping: ReadonlySet<string>,
			): Effect.fn.Return<void, DataError> {
				const applying = projections.filter(
					({ version }) => !skipping.has(version),
				);

				// Each projection decodes what it reads of the batch at once.
				const appliers = yield* Effect.forEach(
					applying,
					({ projection, version }) =>
						prepareProjection(projection, stored).pipe(
							Effect.provide(context as Context.Context<R | SqlClient>),
							Effect.map((apply) => ({ apply, version })),
						),
				);

				for (const event of stored) {
					for (const { apply, version } of appliers) {
						yield* apply(event).pipe(
							// The layer's context holds the client beside `R`.
							Effect.provide(context as Context.Context<R | SqlClient>),
							Effect.catchIf(isSqlError, (error) =>
								Effect.fail(
									toDataError(
										`Projection ${version} failed on event ${event.eventId}`,
									)(error),
								),
							),
							Effect.withSpan(Spans.project, {
								attributes: {
									// `name@version` from the second version on.
									[SpanAttributes.projection]: version,
									[SpanAttributes.eventType]: event.eventType,
								},
							}),
						);
					}
				}
			});

			/**
			 * Runs a decision workflow: folds its state from the query, asks
			 * `choose` what to append, and appends it on the condition of the
			 * same query — atomically with whatever else this transaction
			 * does, as an aggregate append is. When `choose` answers with no
			 * events, nothing is written and the dispatch resolves to an empty
			 * string; otherwise it resolves to the first stored event's id.
			 */
			const runDecision = (
				workflow: DecisionWorkflowDef<any, any, Error, Command, any, R>,
				command: Command,
				state: DispatchState<R>,
				causationId: string,
			): Effect.Effect<string, BusError<Error>> =>
				Effect.gen(function* () {
					const store = yield* storeOf(workflow);

					if (store.transactionBinding !== client) {
						return yield* Effect.fail(
							new WorkflowInternalError(
								"Decision store must share the bus SqlClient",
							),
						);
					}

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

					const metadata = makeEventMetadata({
						correlationId: state.correlationId,
						causationId,
						actor: state.actor,
						context: state.context,
					});

					const appended = yield* store.appendIf(
						tagged,
						{ failIfEventsMatch: decision.query, after: position },
						metadata,
					);

					yield* project(
						appended.map((item) => item.stored),
						state.skipping,
					);

					const domain = tagged.map((item) => item.event);

					state.events.push(...domain);
					tally(
						state.appended,
						store.aggregateType ?? "unknown",
						domain.length,
					);

					for (const listener of config.transactionalListeners ?? []) {
						yield* listener(domain).pipe(Effect.provide(context));
					}

					for (const event of domain) {
						const tag = (event as Tagged)._tag;

						for (const handlerDef of handlersByTag.get(tag) ?? []) {
							const result = yield* handlerDef.handler(event).pipe(
								Effect.provide(context),
								Effect.withSpan(Spans.handle, {
									attributes: { [SpanAttributes.eventType]: tag },
								}),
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

			const allowedWhenRestricted = new Set<string>(
				config.allowWhenRestricted ?? [],
			);

			const run = (
				command: Command,
				state: DispatchState<R>,
				causationId: string,
			): Effect.Effect<string, BusError<Error>> => {
				const workflow = workflows[command._tag];

				if (!workflow) {
					return Effect.fail(
						new WorkflowInternalError(
							`No workflow registered for command tag: ${command._tag}`,
						),
					);
				}

				const allow = allowedWhenRestricted.has(command._tag);

				if (isDecisionWorkflowDef(workflow)) {
					return Effect.provideService(
						runDecision(workflow, command, state, causationId),
						AllowRestricted,
						allow,
					);
				}

				return Effect.gen(function* () {
					const output = yield* workflow
						.runner(command)
						.pipe(Effect.provide(context));

					if (output.events.length > 0) {
						const repository = yield* repositoryOf(workflow);

						const metadata = makeEventMetadata({
							correlationId: state.correlationId,
							causationId,
							actor: state.actor,
							context: state.context,
						});

						const aggregateType = repository.aggregateType ?? "unknown";

						if (repository.append) {
							const stored = yield* Effect.provideService(
								repository.append(
									output.aggregate.id,
									output.aggregate.version,
									output.events,
									metadata,
								),
								AllowRestricted,
								allow,
							);

							yield* project(stored, state.skipping);
						} else if (projections.length > 0) {
							return yield* Effect.fail(
								new WorkflowInternalError(
									`The repository behind ${command._tag} cannot report what it stored, which inline projections need`,
								),
							);
						} else {
							yield* Effect.provideService(
								repository.save(
									output.aggregate.id,
									output.aggregate.version,
									output.events,
									metadata,
								),
								AllowRestricted,
								allow,
							);
						}

						state.events.push(...output.events);
						tally(state.appended, aggregateType, output.events.length);

						for (const listener of config.transactionalListeners ?? []) {
							yield* listener(output.events).pipe(Effect.provide(context));
						}

						for (const event of output.events) {
							const tag = (event as Tagged)._tag;

							for (const handlerDef of handlersByTag.get(tag) ?? []) {
								const result = yield* handlerDef.handler(event).pipe(
									Effect.provide(context),
									Effect.withSpan(Spans.handle, {
										attributes: { [SpanAttributes.eventType]: tag },
									}),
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
						yield* run(nextCommand, state, command._tag);
					}

					if (output.postCommitEffects) {
						state.postCommit.push(...output.postCommitEffects);
					}

					return output.aggregate.id as string;
				});
			};

			/**
			 * Claims the key, or reports what the dispatch that claimed it did.
			 * A concurrent dispatch with the same key blocks on the insert until
			 * the first one commits or rolls back, so there is no window in
			 * which both run.
			 *
			 * The pruner may delete an expired key between the insert that
			 * found it and the read of its result. The key is then free, and
			 * claiming it again succeeds: the next insert reads a fresh
			 * snapshot, and the pruner deletes only keys older than this one
			 * would be, so the loop ends on the next round; a
			 * tenth is a defect.
			 */
			const claim = Effect.fnUntraced(function* (
				key: string,
			): Effect.fn.Return<
				{ readonly claimed: true } | { readonly claimed: false; id: string },
				SqlError
			> {
				for (let round = 1; ; round++) {
					const inserted = yield* sql`
						INSERT INTO ${idempotency} (key) VALUES (${key})
						ON CONFLICT (key) DO NOTHING
						RETURNING key
					`;

					if (inserted.length > 0) return { claimed: true };

					const rows = yield* sql<{ readonly result: string }>`
						SELECT result FROM ${idempotency} WHERE key = ${key}
					`;

					const found = rows[0];

					if (found !== undefined) return { claimed: false, id: found.result };

					if (round >= 10) {
						return yield* Effect.die(
							new Error(`The idempotency key ${key} neither claims nor reads`),
						);
					}
				}
			});

			/**
			 * `eventContext`: the options' context, read once per run of the dispatch.
			 * `joined`: inside a caller's transaction, whose commit is not this one's.
			 */
			const attempt = (
				command: Command,
				options: PgDispatchOptions | undefined,
				eventContext: EventContext | undefined,
				joined: boolean,
			): Effect.Effect<string, BusError<Error>> =>
				Effect.gen(function* () {
					const state: DispatchState<R> = {
						correlationId: options?.correlationId ?? crypto.randomUUID(),
						actor: options?.actor ?? null,
						context: eventContext,
						events: [],
						appended: new Map(),
						postCommit: [],
						skipping: new Set(),
					};

					// A retry's id replaces the one before: its events carry it.
					yield* Effect.annotateCurrentSpan(
						SpanAttributes.correlationId,
						state.correlationId,
					);

					const key = options?.idempotencyKey;

					const outcome = yield* transactional(sql)(
						Effect.gen(function* () {
							// First, while the transaction has written nothing.
							yield* admit(state.skipping);

							if (key !== undefined) {
								const claimed = yield* claim(key);

								if (!claimed.claimed) {
									return { id: claimed.id, repeated: true };
								}
							}

							const id = yield* run(
								command,
								state,
								options?.causationId ?? command._tag,
							);

							if (key !== undefined) {
								yield* sql`UPDATE ${idempotency} SET result = ${id} WHERE key = ${key}`;
							}

							return { id, repeated: false };
						}),
					);

					// A repeat stored nothing: the dispatch it repeats did.
					yield* Effect.annotateCurrentSpan(
						SpanAttributes.eventCount,
						outcome.repeated ? 0 : state.events.length,
					);

					if (outcome.repeated) return outcome.id;

					// A caller's transaction may still roll back, and run again.
					if (!joined) yield* countAppended(state.appended);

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

					return outcome.id;
				});

			const dispatch = (
				command: Command,
				options?: PgDispatchOptions,
			): Effect.Effect<string, BusError<Error>> => {
				const byCommand = [MetricAttributes.command, command._tag] as const;

				const checked = Effect.flatMap(
					checkSealedLog.pipe(Effect.provide(context)),
					() =>
						Effect.flatMap(checkDispatchActor(options), () =>
							Effect.flatMap(
								Effect.serviceOption(sql.transactionService),
								(outer) => {
									const joined = Option.isSome(outer);
									// Per run of the dispatch, not per call of `dispatch`.
									let attempts = 0;

									// Once per run, outside the retries: every attempt and every
									// command it cascades into stores this one.
									const eventContext = storedContext(options?.context);

									const once = Effect.suspend(() => {
										attempts += 1;

										return Effect.andThen(
											attempts > 1
												? count(Metrics.dispatchRetries, ...byCommand)
												: Effect.void,
											attempt(command, options, eventContext, joined),
										);
									}).pipe(
										Effect.tapError((error) =>
											isConcurrencyConflict(error as DataError) === true ||
											isAppendConditionFailed(error) === true
												? count(Metrics.dispatchConflicts, ...byCommand)
												: Effect.void,
										),
									);

									const schedule = config.conflictRetry;

									// Inside a caller's transaction the dispatch is a savepoint of
									// it. A conflict cannot be retried there: the transaction keeps
									// its id, and a writer that was newer stays newer. The caller's
									// unit of work is what has to run again.
									// A decision that lost its race is retried under the same
									// schedule: re-reading its query decides again on the new
									// state.
									return schedule === undefined || joined
										? once
										: Effect.retry(once, {
												schedule,
												while: (error) =>
													isConcurrencyConflict(error as DataError) === true ||
													isAppendConditionFailed(error) === true,
											});
								},
							),
						),
				);

				// A dispatch's reads are not recorded as reads: its events are
				// its record.
				return Effect.withSpan(readingAs("dispatch")(checked), Spans.dispatch, {
					attributes: { [SpanAttributes.command]: command._tag },
				});
			};

			return { dispatch };
		}),
	);
}
