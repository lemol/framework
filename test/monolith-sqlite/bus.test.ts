import { describe, expect, it } from "bun:test";
import {
	type Aggregate,
	type AggregateModel,
	type DataError,
	type EventMetadata,
	type Repository,
	type RepositoryResult,
	eventHandler,
	decideTaggedWorkflow,
} from "@lemol/framework/core";
import { Context, Effect, Layer, Result, Schema } from "effect";
import {
	CommandBus,
	type WorkflowRegistry,
	makeCommandBusLayer,
} from "../../src/monolith-sqlite/bus";

const Bumped = Schema.TaggedStruct("Bumped", { id: Schema.String });
type Bumped = Schema.Schema.Type<typeof Bumped>;

const Bump = Schema.TaggedStruct("Bump", { id: Schema.String });
type Bump = Schema.Schema.Type<typeof Bump>;

const Explode = Schema.TaggedStruct("Explode", { id: Schema.String });
type Explode = Schema.Schema.Type<typeof Explode>;

const Cascade = Schema.TaggedStruct("Cascade", { id: Schema.String });
type Cascade = Schema.Schema.Type<typeof Cascade>;

const Command = Schema.Union([Bump, Explode, Cascade]);
type Command = Schema.Schema.Type<typeof Command>;

interface Boom {
	readonly _tag: "Boom";
}

/** Records what was written so a rolled-back dispatch is observable. */
class FakeRepository implements Repository<string, number, Bumped> {
	readonly saved: Array<{ id: string; events: ReadonlyArray<Bumped> }> = [];
	private committed: Array<{ id: string; events: ReadonlyArray<Bumped> }> = [];

	load(id: string): RepositoryResult<Aggregate<string, number>> {
		return Result.succeed({ id, version: this.committed.length, state: 0 });
	}

	save(
		id: string,
		_expectedVersion: number,
		events: ReadonlyArray<Bumped>,
		_metadata: EventMetadata,
	): RepositoryResult<void> {
		this.saved.push({ id, events });

		return Result.succeed(undefined);
	}

	transaction<A, E>(
		body: () => Result.Result<A, E>,
	): Result.Result<A, E | DataError> {
		const mark = this.saved.length;
		const result = body();

		if (Result.isFailure(result)) {
			this.saved.length = mark;

			return result;
		}

		this.committed = [...this.saved];

		return result;
	}
}

const RepositoryService =
	Context.Service<Repository<string, number, Bumped>>("FakeRepository");

const model: AggregateModel<
	string,
	number,
	Bumped,
	Boom,
	Command,
	Repository<string, number, Bumped>,
	Schema.Json
> = {
	commands: Command,
	events: Schema.toCodecJson(Bumped),
	evolve: (state) => state + 1,
	decide: () => Result.succeed([]),
	repositoryService: RepositoryService,
};

const bumped = (id: string): Bumped => ({ _tag: "Bumped", id });

const aggregate = (id: string): Aggregate<string, number> => ({
	id,
	version: 0,
	state: 0,
});

describe("makeCommandBusLayer", () => {
	const build = (
		repo: FakeRepository,
		recorder: Array<string>,
		decision = false,
	) => {
		const workflows: WorkflowRegistry<
			Command,
			Boom,
			Repository<string, number, Bumped>
		> = {
			Bump: {
				model: { ...model, commands: Bump },
				runner: (command) =>
					Effect.succeed({
						aggregate: aggregate(command.id),
						events: [bumped(command.id)],
						postCommitEffects: [
							Effect.sync(() => {
								recorder.push(`post:${command.id}`);
							}),
						],
					}),
			},
			Explode: {
				model: { ...model, commands: Explode },
				runner: () => Effect.fail({ _tag: "Boom" as const }),
			},
			Cascade: {
				model: { ...model, commands: Cascade },
				runner: (command) =>
					Effect.succeed({
						aggregate: aggregate(command.id),
						events: [bumped(command.id)],
						nextCommands: [{ _tag: "Explode" as const, id: command.id }],
					}),
			},
		};

		const store = Context.Service<any>("DecisionStore");
		const decisionWorkflow = decideTaggedWorkflow(
			store,
			Explode,
			{ query: { items: [] }, initial: 0, evolve: (state: number) => state },
			() => Effect.succeed([]),
		) as any;

		const layer = makeCommandBusLayer<
			Command,
			Boom,
			Repository<string, number, Bumped>
		>({
			workflows: decision
				? { ...workflows, Explode: decisionWorkflow }
				: workflows,
			eventHandlers: [
				eventHandler(Bumped, "Bumped", (event) =>
					Effect.sync(() => {
						recorder.push(`handled:${event.id}`);
					}),
				),
			],
		}).pipe(Layer.provide(Layer.succeed(RepositoryService, repo)));

		return Effect.gen(function* () {
			return yield* Effect.service(CommandBus<Command, Boom>());
		}).pipe(Effect.provide(layer));
	};

	it("keeps post-commit effects scoped to their own dispatch", () => {
		const repo = new FakeRepository();
		const recorder: Array<string> = [];
		const bus = Effect.runSync(build(repo, recorder));

		Effect.runSync(bus.dispatch({ _tag: "Bump", id: "a" }));
		Effect.runSync(bus.dispatch({ _tag: "Bump", id: "b" }));

		// "post:a" must not run again during b's dispatch.
		expect(recorder).toEqual(["handled:a", "post:a", "handled:b", "post:b"]);
	});

	it("surfaces the domain error instead of collapsing it into a string", () => {
		const repo = new FakeRepository();
		const bus = Effect.runSync(build(repo, []));

		const failed = Effect.runSync(
			Effect.result(bus.dispatch({ _tag: "Explode", id: "a" })),
		);

		expect(Result.isFailure(failed)).toBe(true);

		if (Result.isFailure(failed)) expect(failed.failure._tag).toBe("Boom");
	});

	it("rolls the whole cascade back when a nextCommand fails", () => {
		const repo = new FakeRepository();
		const recorder: Array<string> = [];
		const bus = Effect.runSync(build(repo, recorder));

		const failed = Effect.runSync(
			Effect.result(bus.dispatch({ _tag: "Cascade", id: "a" })),
		);

		expect(Result.isFailure(failed)).toBe(true);

		if (Result.isFailure(failed)) expect(failed.failure._tag).toBe("Boom");

		expect(repo.saved).toEqual([]);
		// Post-commit work never runs for a rolled-back dispatch.
		expect(recorder).toEqual(["handled:a"]);
	});
	it("refuses a cascaded decision and rolls the root back", () => {
		const repo = new FakeRepository();
		const bus = Effect.runSync(build(repo, [], true));
		const result = Effect.runSync(
			Effect.result(bus.dispatch({ _tag: "Cascade", id: "a" })),
		);

		expect(result).toMatchObject({
			_tag: "Failure",
			failure: { _tag: "WorkflowInternalError" },
		});
		expect(repo.saved).toEqual([]);
	});
});
