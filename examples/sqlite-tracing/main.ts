/**
 * Accounts keyed by their holder's email address, traced without the
 * address: each store says how an aggregate's id appears on its spans.
 *
 *   bun examples/sqlite-tracing/main.ts
 *   SQLITE_DRIVER=node bun examples/sqlite-tracing/main.ts
 *
 * Shows: `aggregateId: "hashed"` on one store and `"omit"` on another, in one
 * runtime, each store wired with an ordinary `Layer.provide`; the hash is a
 * keyed HMAC-SHA256 any process with the key can repeat, so one account can
 * be followed through a trace; and a key the caller clears after handing it
 * over changes no hash.
 */
import { createHmac } from "node:crypto";
import { CommandBus, SpanAttributes, Spans } from "@lemol/framework/core";
import {
	type SQLiteRepository,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { layerSqlite as layerBunSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { layerSqlite as layerNodeSqlite } from "@lemol/framework/eventstore-sqlite/node-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import { makeSqliteEventStoreSchemaSql } from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer, Tracer } from "effect";
import {
	type Account,
	type AccountCommand,
	type AccountError,
	type AccountEvent,
	accountRepositoryConfig,
	accountWorkflows,
	say,
} from "../bank/domain";
import { describeBank } from "../bank/inspect";
import { expectDescribed } from "../inspect";

// Changing drivers is changing which module `layerSqlite` comes from.
const layerSqlite =
	process.env.SQLITE_DRIVER === "node" ? layerNodeSqlite : layerBunSqlite;

const ada = "ada@example.org";

// In production, a secret from the environment. A fixed key is what lets
// another process — or this check — compute the same hash. A `Buffer`, as
// `Buffer.from(secret)` gives: the store copies it, not a view of it.
const key = Buffer.from("example-trace-key");
const expectedHash = createHmac("sha256", "example-trace-key")
	.update(ada)
	.digest("hex");

/** Every span the program starts, kept to be read afterwards. */
const spans: Array<Tracer.NativeSpan> = [];

const Recording = Layer.succeed(
	Tracer.Tracer,
	Tracer.make({
		span: (options) => {
			const span = new Tracer.NativeSpan(options);

			spans.push(span);

			return span;
		},
	}),
);

type AccountRepository = SQLiteRepository<string, Account, AccountEvent>;

/** One branch of the bank: a store of its own, and a bus over it. */
const branch = (name: string, store: ReturnType<typeof layerSqlite>) => {
	const Repository = Context.Service<AccountRepository>(
		`examples/${name}/AccountRepository`,
	);

	return makeCommandBusLayer<AccountCommand, AccountError, AccountRepository>(
		{ workflows: accountWorkflows(Repository) },
		`examples/${name}/Bus`,
	).pipe(
		Layer.provideMerge(
			Layer.effect(
				Repository,
				makeSQLiteRepository({
					...accountRepositoryConfig,
					tableName: "events",
				}),
			),
		),
		// Provided, not merged: the store's policy is bound to the store, and
		// the repository takes it when it is built.
		Layer.provide(store),
	);
};

const schemaStatements = makeSqliteEventStoreSchemaSql();

const North = branch(
	"north",
	layerSqlite({
		dbPath: ":memory:",
		schemaStatements,
		aggregateId: "hashed",
		aggregateIdKey: key,
	}),
);

const South = branch(
	"south",
	layerSqlite({ dbPath: ":memory:", schemaStatements, aggregateId: "omit" }),
);

const NorthBus = CommandBus<AccountCommand, AccountError>("examples/north/Bus");
const SouthBus = CommandBus<AccountCommand, AccountError>("examples/south/Bus");

const program = Effect.gen(function* () {
	const north = yield* Effect.service(NorthBus);
	const south = yield* Effect.service(SouthBus);

	yield* say("1. The north branch hashes account ids on its spans");
	yield* north
		.dispatch({ _tag: "OpenAccount", id: ada, owner: "Ada" })
		.pipe(Effect.withSpan("north"));

	// The store copied the key when it was built: clearing the caller's
	// array, as one might once a secret has been handed over, changes no hash.
	key.fill(0);

	yield* north
		.dispatch({ _tag: "Deposit", id: ada, amount: 100n })
		.pipe(Effect.withSpan("north"));

	yield* say("2. The south branch, in the same runtime, leaves them out");
	yield* south
		.dispatch({ _tag: "OpenAccount", id: ada, owner: "Ada" })
		.pipe(Effect.withSpan("south"));
	yield* south
		.dispatch({ _tag: "Deposit", id: ada, amount: 100n })
		.pipe(Effect.withSpan("south"));
});

await Effect.runPromise(
	program.pipe(
		Effect.provide(Layer.merge(North, South)),
		Effect.provide(Recording),
	),
);

const within = (span: Tracer.AnySpan, ancestor: Tracer.NativeSpan): boolean => {
	let current: Tracer.AnySpan | undefined = span;

	while (current?._tag === "Span") {
		const parent: Tracer.AnySpan | undefined =
			current.parent._tag === "Some" ? current.parent.value : undefined;

		if (parent === ancestor) return true;

		current = parent;
	}

	return false;
};

const aggregateSpans = (branchName: string) => {
	const roots = spans.filter((span) => span.name === branchName);

	return spans.filter(
		(span) =>
			(span.name === Spans.load || span.name === Spans.append) &&
			roots.some((root) => within(span, root)),
	);
};

const north = aggregateSpans("north");
const south = aggregateSpans("south");

const northIds = new Set(
	north.map((span) => span.attributes.get(SpanAttributes.aggregateId)),
);

const southIds = south.filter((span) =>
	span.attributes.has(SpanAttributes.aggregateId),
);

const leaked = spans.filter((span) =>
	[...span.attributes.values()].some((value) => String(value).includes(ada)),
);

console.log(
	`    north: ${north.length} spans, aggregate.id ${[...northIds].join(", ").slice(0, 16)}…`,
);
console.log(
	`    south: ${south.length} spans, ${southIds.length} with aggregate.id`,
);
console.log(`    spans naming ${ada}: ${leaked.length}`);

if (
	north.length !== 4 ||
	northIds.size !== 1 ||
	!northIds.has(expectedHash) ||
	south.length !== 4 ||
	southIds.length !== 0 ||
	leaked.length !== 0
) {
	throw new Error("aggregate.id did not follow each store's policy");
}

console.log(
	"each store kept its own policy; the key held after it was cleared",
);

// What it declares, described, and checked like the rest of its outcome.
expectDescribed(describeBank({ name: "bank-traced" }), {
	aggregates: ["Account"],
	personal: 1,
});
