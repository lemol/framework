import { type Context, Effect, Result, type Schema } from "effect";
import type { Decision, TaggedEvent, TaggedEventStore } from "./boundary";
import {
	SpanAttributes,
	Spans,
	aggregateIdFormatterOf,
	aggregateSpanAttributes,
} from "./observability";
import { aggregateIdsUnderPrivacy } from "./privacy-settings";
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
 * A workflow whose state is folded from a query instead of loaded by id. The
 * bus runs it like any other workflow: it queries the store, folds the
 * matching events, asks `choose` what to append, and appends it on the
 * condition of the same query, in the dispatch's transaction. Losing the race
 * fails with `AppendConditionFailed`, which the bus retries under
 * `conflictRetry` like a version conflict.
 *
 * The query — and so the consistency boundary — may depend on the command:
 * pass a function of it when each command asks a different question.
 *
 * A decision workflow appends nothing when `choose` answers with no events;
 * the dispatch then resolves to an empty string. Otherwise it resolves to
 * the first stored event's id, which is also what an idempotency key repeats.
 * Decision workflows do not cascade: `choose` answers with tagged events
 * only.
 *
 * On the synchronous SQLite bus the whole dispatch runs inside `runSync`, so
 * `choose` must not suspend there — as with any other workflow it runs.
 */
export interface DecisionWorkflowDef<
	State,
	Event,
	Error,
	Command,
	Position,
	R = never,
> {
	readonly kind: "decision";
	readonly commandSchema: Schema.Schema<Command>;
	readonly storeService: Context.Service<
		TaggedEventStore<Event, Position>,
		TaggedEventStore<Event, Position>
	>;
	readonly decision:
		| Decision<State, Event>
		| ((command: Command) => Decision<State, Event>);
	readonly choose: (
		state: State,
		command: Command,
	) => Effect.Effect<ReadonlyArray<TaggedEvent<Event>>, Error, R>;
}

/** Whether a registry entry is folded from a query rather than loaded by id. */
export const isDecisionWorkflowDef = <Workflow>(
	workflow: Workflow,
): workflow is Extract<Workflow, { readonly kind: "decision" }> =>
	(workflow as { readonly kind?: unknown } | undefined)?.kind === "decision";

/**
 * The workflow a rule with no aggregate needs: fold the decision's state from
 * its query and let `choose` answer with the tagged events to append. The bus
 * persists them, projects and notifies in the same transaction.
 */
export function decideTaggedWorkflow<State, Event, Error, Command, Position, R>(
	storeService: Context.Service<
		TaggedEventStore<Event, Position>,
		TaggedEventStore<Event, Position>
	>,
	commandSchema: Schema.Schema<Command>,
	decision:
		| Decision<State, Event>
		| ((command: Command) => Decision<State, Event>),
	choose: (
		state: State,
		command: Command,
	) => Effect.Effect<ReadonlyArray<TaggedEvent<Event>>, Error, R>,
): DecisionWorkflowDef<State, Event, Error, Command, Position, R> {
	return { kind: "decision", commandSchema, storeService, decision, choose };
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
			const id = aggregateId(command);

			const load: Effect.Effect<
				Aggregate<Id, State>,
				DataError
			> = Effect.suspend(() => {
				const loaded = repository.load(id);

				return Result.isResult(loaded) ? Effect.fromResult(loaded) : loaded;
			});

			// A store that answers synchronously — the one with `transaction` —
			// cannot open a span of its own, so its load gets one here.
			const formatId = yield* aggregateIdsUnderPrivacy(
				aggregateIdFormatterOf(repository),
				repository.aggregateType,
			);

			const aggregate = yield* "transaction" in repository
				? Effect.withSpan(load, Spans.load, {
						attributes: aggregateSpanAttributes(formatId, String(id), {
							[SpanAttributes.aggregateType]: repository.aggregateType,
						}),
					})
				: load;

			const events = yield* Effect.fromResult(
				model.decide(aggregate.state, command),
			);

			return { aggregate, events };
		}),
	};
}
