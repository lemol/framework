/**
 * Orders, to time out: placed, then paid or cancelled. Small on purpose; the
 * point is the process manager that cancels an order left unpaid.
 */
import {
	type AggregateModel,
	type AnyRepository,
	type WorkflowRegistry,
	decideWorkflow,
} from "@lemol/framework/core";
import { type Context, Result, Schema } from "effect";

export const PlaceOrder = Schema.TaggedStruct("PlaceOrder", {
	id: Schema.String,
});
export const PayOrder = Schema.TaggedStruct("PayOrder", { id: Schema.String });
export const CancelOrder = Schema.TaggedStruct("CancelOrder", {
	id: Schema.String,
	reason: Schema.String,
});

export const OrderCommand = Schema.Union([PlaceOrder, PayOrder, CancelOrder]);
export type OrderCommand = Schema.Schema.Type<typeof OrderCommand>;

export const OrderPlaced = Schema.TaggedStruct("OrderPlaced", {
	id: Schema.String,
});
export const OrderPaid = Schema.TaggedStruct("OrderPaid", {
	id: Schema.String,
});
export const OrderCancelled = Schema.TaggedStruct("OrderCancelled", {
	id: Schema.String,
	reason: Schema.String,
});

export const OrderEvent = Schema.Union([
	OrderPlaced,
	OrderPaid,
	OrderCancelled,
]);
export type OrderEvent = Schema.Schema.Type<typeof OrderEvent>;

export interface Order {
	readonly id: string;
	readonly status: "new" | "placed" | "paid" | "cancelled";
}

export type OrderError = {
	readonly _tag: "OrderNotPlaced";
	readonly status: Order["status"];
};

const evolve = (state: Order, event: OrderEvent): Order => {
	switch (event._tag) {
		case "OrderPlaced":
			return { ...state, status: "placed" };
		case "OrderPaid":
			return { ...state, status: "paid" };
		case "OrderCancelled":
			return { ...state, status: "cancelled" };
	}
};

/** Only a placed order is paid or cancelled; a placed one is not placed again. */
const decide = (
	state: Order,
	command: OrderCommand,
): Result.Result<ReadonlyArray<OrderEvent>, OrderError> => {
	if (command._tag === "PlaceOrder") {
		return state.status === "new"
			? Result.succeed([{ _tag: "OrderPlaced", id: command.id }])
			: Result.fail({ _tag: "OrderNotPlaced", status: state.status });
	}

	if (state.status !== "placed") {
		return Result.fail({ _tag: "OrderNotPlaced", status: state.status });
	}

	return Result.succeed([
		command._tag === "PayOrder"
			? { _tag: "OrderPaid", id: command.id }
			: { _tag: "OrderCancelled", id: command.id, reason: command.reason },
	]);
};

export const orderSource = {
	aggregateType: "Order",
	events: Schema.toCodecJson(OrderEvent) as Schema.Codec<
		OrderEvent,
		Schema.Json
	>,
	schemaVersion: 1,
} as const;

export const orderRepositoryConfig = {
	...orderSource,
	evolve,
	initial: (id: string): Order => ({ id, status: "new" }),
} as const;

export const orderWorkflows = <
	Repo extends AnyRepository<string, Order, OrderEvent>,
>(
	repositoryService: Context.Service<Repo, Repo>,
): WorkflowRegistry<OrderCommand, OrderError, Repo> => {
	const model: AggregateModel<
		string,
		Order,
		OrderEvent,
		OrderError,
		OrderCommand,
		Repo
	> = {
		commands: OrderCommand,
		events: orderSource.events,
		evolve,
		decide,
		repositoryService,
	};

	return {
		PlaceOrder: decideWorkflow(model, PlaceOrder, (command) => command.id),
		PayOrder: decideWorkflow(model, PayOrder, (command) => command.id),
		CancelOrder: decideWorkflow(model, CancelOrder, (command) => command.id),
	};
};
