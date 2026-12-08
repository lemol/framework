import {
	type AggregateModel,
	type AnyWorkflowDef,
	type EventMetadata,
	type WorkflowRegistry,
	decideWorkflow,
} from "@lemol/framework/core";
import { type Context, Effect, Result, Schema } from "effect";

/** The aggregate every store suite exercises: a counter that only adds. */
export const Counted = Schema.TaggedStruct("Counted", {
	id: Schema.String,
	amount: Schema.BigInt,
});
export type Counted = Schema.Schema.Type<typeof Counted>;

export const Reset = Schema.TaggedStruct("Reset", { id: Schema.String });
export type Reset = Schema.Schema.Type<typeof Reset>;

export const CounterEvent = Schema.Union([Counted, Reset]);
export type CounterEvent = Schema.Schema.Type<typeof CounterEvent>;

export const CounterEventCodec: Schema.Codec<CounterEvent, Schema.Json> =
	Schema.toCodecJson(CounterEvent);

export interface Counter {
	readonly id: string;
	readonly total: bigint;
}

export const CounterSnapshot: Schema.Codec<Counter, Schema.Json> =
	Schema.toCodecJson(
		Schema.Struct({ id: Schema.String, total: Schema.BigInt }),
	);

export const evolve = (state: Counter, event: CounterEvent): Counter =>
	event._tag === "Counted"
		? { ...state, total: state.total + event.amount }
		: { ...state, total: 0n };

export const initial = (id: string): Counter => ({ id, total: 0n });

export const counted = (id: string, amount: bigint): Counted => ({
	_tag: "Counted",
	id,
	amount,
});

export const metadata: EventMetadata = {
	correlationId: "corr-1",
	causationId: "Increment",
	actor: "tester",
};

export const counterConfig = {
	aggregateType: "Counter",
	events: CounterEventCodec,
	schemaVersion: 1,
	evolve,
	initial,
} as const;

export const Increment = Schema.TaggedStruct("Increment", {
	id: Schema.String,
	amount: Schema.BigInt,
});

/** Writes as if the stream were empty: a stale writer, which always conflicts. */
export const Stale = Schema.TaggedStruct("Stale", { id: Schema.String });

export type CounterCommand =
	| Schema.Schema.Type<typeof Increment>
	| Schema.Schema.Type<typeof Stale>;

/** A counter's workflows, over whichever repository a suite wires. */
export const counterWorkflows = <Repo>(
	repository: Context.Service<Repo, Repo>,
): WorkflowRegistry<CounterCommand, never, Repo> => {
	const model = {
		commands: Schema.Union([Increment, Stale]),
		events: CounterEventCodec,
		evolve,
		decide: (_state: Counter, command: CounterCommand) =>
			Result.succeed(
				command._tag === "Increment"
					? [counted(command.id, command.amount)]
					: [],
			),
		repositoryService: repository,
	} as unknown as AggregateModel<
		string,
		Counter,
		CounterEvent,
		never,
		CounterCommand,
		any
	>;

	const stale: AnyWorkflowDef<CounterCommand, CounterCommand, never, never> = {
		model,
		runner: (command) =>
			Effect.succeed({
				aggregate: { id: command.id, version: 0, state: initial(command.id) },
				events: [counted(command.id, 1n)],
			}),
	};

	return {
		Increment: decideWorkflow(model, Increment, (command) => command.id),
		Stale: stale,
	} as unknown as WorkflowRegistry<CounterCommand, never, Repo>;
};
