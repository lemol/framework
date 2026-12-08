import type { EventMetadata } from "@lemol/framework/core";
import { Schema } from "effect";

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
