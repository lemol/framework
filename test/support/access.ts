import {
	type AggregateModel,
	type AnyRepository,
	type WorkflowRegistry,
	decideWorkflow,
} from "@lemol/framework/core";
import type { AccessRecord } from "@lemol/framework/privacy";
import { type Context, Result, Schema } from "effect";
import {
	type Customer,
	type CustomerEvent,
	CustomerEventCodec,
	evolveCustomer,
} from "./customer";

/**
 * Commands over the customer of `./customer`, so a dispatch loads an
 * aggregate whose declared fields are sealed: what the access suites need
 * to show a dispatch is not recorded.
 */
export const ChangeEmail = Schema.TaggedStruct("ChangeEmail", {
	id: Schema.String,
	email: Schema.String,
});

export type CustomerCommand = Schema.Schema.Type<typeof ChangeEmail>;

export const customerWorkflows = <
	Repo extends AnyRepository<string, Customer, CustomerEvent>,
>(
	service: Context.Service<Repo, Repo>,
): WorkflowRegistry<CustomerCommand, never, Repo> => {
	const model: AggregateModel<
		string,
		Customer,
		CustomerEvent,
		never,
		CustomerCommand,
		Repo
	> = {
		commands: ChangeEmail,
		events: CustomerEventCodec,
		evolve: evolveCustomer,
		decide: (_state, command) =>
			Result.succeed([
				{ _tag: "EmailChanged", id: command.id, email: command.email },
			]),
		repositoryService: service,
	};

	return {
		ChangeEmail: decideWorkflow(model, ChangeEmail, (command) => command.id),
	};
};

/** A record without the parts a test cannot know: its id and its instant. */
export const withoutIdAndAt = (
	records: ReadonlyArray<AccessRecord>,
): ReadonlyArray<Omit<AccessRecord, "id" | "at">> =>
	records.map(({ id: _id, at: _at, ...rest }) => rest);
