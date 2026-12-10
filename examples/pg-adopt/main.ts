import { randomBytes } from "node:crypto";
/**
 * Adopting field encryption on a Postgres log written in the clear, redacting
 * a stray value in free text, and forgetting a customer whose events predated
 * protection.
 *
 *   bun examples/pg-adopt/main.ts
 *   PG_DRIVER=bun bun examples/pg-adopt/main.ts
 *
 * Shows: a customer log starts with no personal-data declarations and no
 * protection, storing names and emails in the clear alongside snapshots and a
 * read model (`customers`). Protection (`protect: encrypted()`) is then wired
 * on writers and `adoptPgProtection` seals the older events in bounded batches
 * while a writer keeps dispatching new commands — no dispatch fails, the clear
 * snapshots are deleted, each rewritten event gets a row in `event_rewrites`
 * with payload hashes (never the payload) and its rows in the subject index,
 * and rebuilding the read model from the rewritten log matches what it held
 * before.
 *
 * Next, `redactPgEvent` clears a card number pasted into an undeclared
 * free-text note without changing the event's position or version. Last,
 * `forget` erases a customer whose events were written before protection, and
 * `verifyForgotten` finds nothing left.
 */
import { checkPolicy, definePolicy } from "@lemol/framework/core";
import {
	type AggregateModel,
	decideWorkflow,
	defineProjection,
	on,
	personal,
} from "@lemol/framework/core";
import {
	type PgRepository,
	installPgEventStore,
	installSchema,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { installPgEventRewrites } from "@lemol/framework/eventstore-pg/rewrite";
import { describeSystem } from "@lemol/framework/inspect";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import {
	type SubjectKeys,
	encrypted,
	layerLocalKeyWrap,
} from "@lemol/framework/privacy";
import {
	findPgValues,
	installPgErasure,
	installPgSubjectKeys,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import {
	adoptPgProtection,
	redactPgEvent,
} from "@lemol/framework/privacy-pg/rewrite";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import {
	Config,
	Context,
	Effect,
	Layer,
	Redacted,
	Result,
	Schema,
} from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { say } from "../bank/domain";
import { layerExampleDatabase } from "../bank/pg";
import { expectDescribed } from "../inspect";

// Commands for the customer directory.
const RegisterCustomer = Schema.TaggedStruct("RegisterCustomer", {
	id: Schema.String,
	name: Schema.String,
	email: Schema.String,
});

const ChangeEmail = Schema.TaggedStruct("ChangeEmail", {
	id: Schema.String,
	email: Schema.String,
});

const AddNote = Schema.TaggedStruct("AddNote", {
	id: Schema.String,
	note: Schema.String,
});

const CustomerCommand = Schema.Union([RegisterCustomer, ChangeEmail, AddNote]);

type CustomerCommand = Schema.Schema.Type<typeof CustomerCommand>;

// The events as they were written before personal fields were declared.
const UndeclaredCustomerEvent = Schema.Union([
	Schema.TaggedStruct("CustomerRegistered", {
		id: Schema.String,
		name: Schema.String,
		email: Schema.String,
	}),
	Schema.TaggedStruct("EmailChanged", {
		id: Schema.String,
		email: Schema.String,
	}),
	Schema.TaggedStruct("NoteAdded", {
		id: Schema.String,
		note: Schema.NullOr(Schema.String),
	}),
]);

// The same events, with name and email declared personal.
const name = personal(Schema.String, { category: "name", erased: "" });
const email = personal(Schema.String, {
	category: "contact",
	erased: "erased@invalid.example",
});

const CustomerRegistered = Schema.TaggedStruct("CustomerRegistered", {
	id: Schema.String,
	name,
	email,
});

const EmailChanged = Schema.TaggedStruct("EmailChanged", {
	id: Schema.String,
	email,
});

// Free-text note: not declared personal, so a stray value is cleared by redact.
const NoteAdded = Schema.TaggedStruct("NoteAdded", {
	id: Schema.String,
	note: Schema.NullOr(Schema.String),
});

const CustomerEvent = Schema.Union([
	CustomerRegistered,
	EmailChanged,
	NoteAdded,
]);

type CustomerEvent = Schema.Schema.Type<typeof CustomerEvent>;

interface Customer {
	readonly id: string;
	readonly registered: boolean;
	readonly name: string;
	readonly email: string;
	readonly note: string | null;
}

const UndeclaredCustomerState: Schema.Codec<Customer, Schema.Json> =
	Schema.toCodecJson(
		Schema.Struct({
			id: Schema.String,
			registered: Schema.Boolean,
			name: Schema.String,
			email: Schema.String,
			note: Schema.NullOr(Schema.String),
		}),
	);

const CustomerState: Schema.Codec<Customer, Schema.Json> = Schema.toCodecJson(
	Schema.Struct({
		id: Schema.String,
		registered: Schema.Boolean,
		name,
		email,
		note: Schema.NullOr(Schema.String),
	}),
);

type CustomerError =
	| { readonly _tag: "CustomerAlreadyRegistered"; readonly id: string }
	| { readonly _tag: "CustomerNotFound"; readonly id: string };

const initialCustomer = (id: string): Customer => ({
	id,
	registered: false,
	name: "",
	email: "",
	note: null,
});

const evolveCustomer = (state: Customer, event: CustomerEvent): Customer => {
	switch (event._tag) {
		case "CustomerRegistered":
			return {
				...state,
				registered: true,
				name: event.name,
				email: event.email,
			};
		case "EmailChanged":
			return { ...state, email: event.email };
		case "NoteAdded":
			return { ...state, note: event.note };
	}
};

const decideCustomer = (
	state: Customer,
	command: CustomerCommand,
): Result.Result<ReadonlyArray<CustomerEvent>, CustomerError> => {
	if (command._tag === "RegisterCustomer") {
		return state.registered
			? Result.fail({ _tag: "CustomerAlreadyRegistered", id: state.id })
			: Result.succeed([
					{
						_tag: "CustomerRegistered",
						id: command.id,
						name: command.name,
						email: command.email,
					},
				]);
	}

	if (!state.registered) {
		return Result.fail({ _tag: "CustomerNotFound", id: state.id });
	}

	if (command._tag === "AddNote") {
		return Result.succeed([
			{ _tag: "NoteAdded", id: command.id, note: command.note },
		]);
	}

	return Result.succeed([
		{ _tag: "EmailChanged", id: command.id, email: command.email },
	]);
};

// The protected source, once protection is turned on.
const customerSource = {
	aggregateType: "Customer",
	events: Schema.toCodecJson(CustomerEvent),
	schemaVersion: 1,
	subject: "id",
	protect: encrypted(),
} as const;

const customerWithSnapshots = {
	...customerSource,
	snapshots: { codec: CustomerState, schemaVersion: 1, every: 2 },
} as const;

// A repository from before protection: writes events and snapshots in the clear.
const makeClearRepository = makePgRepository({
	aggregateType: "Customer",
	events: Schema.toCodecJson(UndeclaredCustomerEvent),
	schemaVersion: 1,
	snapshots: { codec: UndeclaredCustomerState, schemaVersion: 1, every: 2 },
	evolve: evolveCustomer,
	initial: initialCustomer,
});

type CustomerRepository = PgRepository<string, Customer, CustomerEvent>;

const CustomerRepository = Context.Service<CustomerRepository>(
	"examples/AdoptCustomerRepository",
);

const CustomerRepositoryLive = Layer.effect(
	CustomerRepository,
	makePgRepository({
		...customerWithSnapshots,
		evolve: evolveCustomer,
		initial: initialCustomer,
	}),
);

const READ_MODEL_SQL = [
	`CREATE TABLE IF NOT EXISTS customers (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  email TEXT NOT NULL
)`,
];

const sqlClient = Effect.service(SqlClient);

const customersProjection = defineProjection({
	name: "customers",
	on: [
		on(customerSource, {
			CustomerRegistered: (event) =>
				Effect.flatMap(
					sqlClient,
					(sql) =>
						sql`INSERT INTO customers (id, name, email) VALUES (${event.id}, ${event.name}, ${event.email})`,
				),
			EmailChanged: (event) =>
				Effect.flatMap(
					sqlClient,
					(sql) =>
						sql`UPDATE customers SET email = ${event.email} WHERE id = ${event.id}`,
				),
		}),
	],
	forget: (subject) =>
		Effect.flatMap(
			sqlClient,
			(sql) => sql`DELETE FROM customers WHERE id = ${subject}`,
		),
	reset: Effect.flatMap(sqlClient, (sql) => sql`TRUNCATE customers`),
});

interface CustomerRow {
	readonly id: string;
	readonly name: string;
	readonly email: string;
}

const readCustomers = Effect.flatMap(
	sqlClient,
	(sql) => sql<CustomerRow>`SELECT id, name, email FROM customers ORDER BY id`,
);

const model: AggregateModel<
	string,
	Customer,
	CustomerEvent,
	CustomerError,
	CustomerCommand,
	CustomerRepository
> = {
	commands: CustomerCommand,
	events: customerSource.events,
	evolve: evolveCustomer,
	decide: decideCustomer,
	repositoryService: CustomerRepository,
};

const workflows = {
	RegisterCustomer: decideWorkflow(
		model,
		RegisterCustomer,
		(command) => command.id,
	),
	ChangeEmail: decideWorkflow(model, ChangeEmail, (command) => command.id),
	AddNote: decideWorkflow(model, AddNote, (command) => command.id),
};

const Bus = PgCommandBus<CustomerCommand, CustomerError>();

const masterKey = randomBytes(32).toString("base64");

const AppLayer = makePgCommandBusLayer<
	CustomerCommand,
	CustomerError,
	CustomerRepository | SubjectKeys
>({
	workflows,
}).pipe(
	Layer.provideMerge(CustomerRepositoryLive),
	Layer.provideMerge(
		layerPgSubjectKeys({ cacheFor: "30 seconds" }).pipe(
			Layer.provideMerge(
				layerLocalKeyWrap(
					Config.succeed(Redacted.make(masterKey)),
					"master-1",
				).pipe(Layer.orDie),
			),
		),
	),
);

// Every name and address the customers gave, whole: long enough that random
// ciphertext does not hold one by chance, as it might "Bob".
const names = [
	"Alice Ashworth",
	"Bob Bramley",
	"Carol Carmody",
	"Dave Davenport",
	"Erin Ellery",
	"Frank Fairbanks",
	"Grace Greenaway",
	"Heidi Hargreaves",
	"Ivan Ivanovich",
	"Judy Jameson",
];

const addresses = [
	"alice@example.com",
	"alice+2@example.com",
	"bob@example.com",
	"bob+2@example.com",
	"carol@example.com",
	"dave@example.com",
	"erin@example.com",
	"erin+2@example.com",
	"frank@example.com",
	"frank+2@example.com",
	"grace@example.com",
	"heidi@example.com",
	"ivan@example.com",
	"judy@example.com",
];

const given = [...names, ...addresses];

const card = "4111 1111 1111 1111";

/** Whether any of `values` is in these tables, as stored. */
const heldIn = (values: ReadonlyArray<string>, tables: ReadonlyArray<string>) =>
	Effect.map(findPgValues(values, { tables }), (found) => found.length > 0);

const metadata = {
	correlationId: "legacy-import",
	causationId: "seed",
	actor: "legacy-import",
};

const checkExamplePolicy = (() => {
	const policy = definePolicy({
		categories: {
			name: { protection: "encrypted" },
			contact: { protection: "encrypted" },
		},
	});

	return checkPolicy(policy, { sources: [customerWithSnapshots] });
})();

const program = Effect.gen(function* () {
	const sql = yield* SqlClient;
	const clear = yield* makeClearRepository;
	const bus = yield* Effect.service(Bus);
	const customers = yield* CustomerRepository;
	const projector = yield* makePgProjector(customersProjection);

	const erasure = yield* makePgErasure({
		sources: [customerWithSnapshots],
		projections: [],
	});

	yield* say("1. A customer log written in the clear, before protection");

	const initialCustomers = [
		{ id: "cust-1", name: "Alice Ashworth", email: "alice@example.com" },
		{ id: "cust-2", name: "Bob Bramley", email: "bob@example.com" },
		{ id: "cust-3", name: "Carol Carmody", email: "carol@example.com" },
		{ id: "cust-4", name: "Dave Davenport", email: "dave@example.com" },
		{ id: "cust-5", name: "Erin Ellery", email: "erin@example.com" },
		{ id: "cust-6", name: "Frank Fairbanks", email: "frank@example.com" },
	];

	for (const entry of initialCustomers) {
		yield* clear.save(
			entry.id,
			0,
			[
				{
					_tag: "CustomerRegistered",
					id: entry.id,
					name: entry.name,
					email: entry.email,
				},
			],
			metadata,
		);
	}

	yield* clear.save(
		"cust-1",
		1,
		[{ _tag: "EmailChanged", id: "cust-1", email: "alice+2@example.com" }],
		metadata,
	);
	yield* clear.save(
		"cust-2",
		1,
		[
			{ _tag: "EmailChanged", id: "cust-2", email: "bob+2@example.com" },
			{
				_tag: "NoteAdded",
				id: "cust-2",
				note: "customer pasted card 4111 1111 1111 1111",
			},
		],
		metadata,
	);

	// Loading after 2+ events writes snapshots in the clear.
	yield* clear.load("cust-1");
	yield* clear.load("cust-2");
	yield* projector.catchUp;

	const eventsBefore = yield* sql<{ readonly text: string }>`
		SELECT payload::text AS text FROM events ORDER BY global_seq
	`;

	const snapshotsBefore = yield* sql<{ readonly text: string }>`
		SELECT payload::text AS text FROM snapshots
	`;

	const namesInEventsBefore = yield* heldIn(given, ["events"]);

	yield* say(
		`    ${eventsBefore.length} events, ${snapshotsBefore.length} snapshots, names in events before: ${namesInEventsBefore}`,
	);

	yield* say(
		"2. Adopt field encryption in batches while a writer keeps dispatching",
	);

	const liveCommands: ReadonlyArray<CustomerCommand> = [
		{
			_tag: "RegisterCustomer",
			id: "cust-7",
			name: "Grace Greenaway",
			email: "grace@example.com",
		},
		{
			_tag: "RegisterCustomer",
			id: "cust-8",
			name: "Heidi Hargreaves",
			email: "heidi@example.com",
		},
		{
			_tag: "ChangeEmail",
			id: "cust-5",
			email: "erin+2@example.com",
		},
		{
			_tag: "RegisterCustomer",
			id: "cust-9",
			name: "Ivan Ivanovich",
			email: "ivan@example.com",
		},
		{
			_tag: "ChangeEmail",
			id: "cust-6",
			email: "frank+2@example.com",
		},
		{
			_tag: "RegisterCustomer",
			id: "cust-10",
			name: "Judy Jameson",
			email: "judy@example.com",
		},
	];

	const writer = Effect.gen(function* () {
		let succeeded = 0;
		let failed = 0;

		for (const command of liveCommands) {
			const outcome = yield* Effect.result(bus.dispatch(command));

			if (Result.isSuccess(outcome)) {
				succeeded += 1;
			} else {
				failed += 1;
			}
		}

		return { succeeded, failed };
	});

	const [adopted, dispatches] = yield* Effect.all(
		[
			adoptPgProtection(customerSource, {
				reason: "adopt field encryption",
				actor: "ops-1",
				batchSize: 2,
				projections: [customersProjection],
				snapshots: { Customer: "snapshots" },
			}),
			writer,
		],
		{ concurrency: "unbounded" },
	);

	const [snapshotsAfter] = yield* sql<{ readonly count: string }>`
		SELECT count(*)::text AS count FROM snapshots
	`;

	const rewriteRows = yield* sql<{ readonly event_id: string }>`
		SELECT event_id::text AS event_id FROM event_rewrites
	`;

	const namesInEventsAfter = yield* heldIn(given, ["events"]);
	const rewritesHoldPlaintext = yield* heldIn(
		[...given, card],
		["event_rewrites", "event_rewrites_runs"],
	);

	yield* say(
		`    adopted ${adopted.rewritten} events; stale: ${adopted.stale.join(", ")}; left: ${adopted.left.length}`,
	);
	yield* say(
		`    concurrent dispatches: ${dispatches.succeeded} succeeded, ${dispatches.failed} failed`,
	);
	yield* say(
		`    names in events after: ${namesInEventsAfter}; snapshots left: ${snapshotsAfter?.count}; rewrite records: ${rewriteRows.length}`,
	);

	yield* say(
		"3. Rebuild the read model from the rewritten log and compare with before",
	);
	yield* projector.catchUp;

	const beforeRebuild = yield* readCustomers;

	yield* projector.rebuild;

	const afterRebuild = yield* readCustomers;

	const rebuildMatches =
		JSON.stringify(afterRebuild) === JSON.stringify(beforeRebuild);

	yield* say(
		`    ${afterRebuild.length} customers, rebuilt read model matches before: ${rebuildMatches}`,
	);

	yield* say("4. Redact a card number pasted into a free-text note");

	const [noteBefore] = yield* sql<{
		readonly event_id: string;
		readonly global_seq: string;
		readonly version: number;
	}>`
		SELECT event_id::text AS event_id, global_seq::text AS global_seq, version
		FROM events WHERE event_type = 'NoteAdded'
	`;

	if (noteBefore === undefined) {
		throw new Error("Expected NoteAdded event");
	}

	const redacted = yield* redactPgEvent(noteBefore.event_id, ["note"], {
		sources: [customerSource],
		reason: "card number in free text",
		actor: "dpo-2",
		projections: [customersProjection],
		snapshots: { Customer: "snapshots" },
	});

	const [noteAfter] = yield* sql<{
		readonly event_id: string;
		readonly global_seq: string;
		readonly version: number;
		readonly payload: string;
	}>`
		SELECT event_id::text AS event_id, global_seq::text AS global_seq, version, payload::text AS payload
		FROM events WHERE event_id = ${noteBefore.event_id}::uuid
	`;

	const cardInEvents = yield* heldIn([card], ["events"]);

	const positionAndVersionKept =
		noteAfter?.global_seq === noteBefore.global_seq &&
		noteAfter?.version === noteBefore.version;

	yield* say(
		`    redacted note: card in events: ${cardInEvents}; position and version kept: ${positionAndVersionKept}`,
	);

	yield* say("5. Forget cust-1, whose events were written before protection");

	yield* erasure.forget("cust-1", {
		reason: "erasure request 2026-240",
		actor: "dpo-2",
	});

	const alice = yield* customers.load("cust-1");
	const bob = yield* customers.load("cust-2");
	const verified = yield* erasure.verifyForgotten("cust-1");

	yield* projector.rebuild;

	const afterForget = yield* readCustomers;
	// Every table of the schema, the read model among them.
	const aliceFound = yield* findPgValues([
		"Alice Ashworth",
		"alice@example.com",
		"alice+2@example.com",
	]);

	yield* say(
		`    cust-1 loads erased: (${alice.state.name}, ${alice.state.email}) at v${alice.version}; remaining: ${verified.remaining.length}`,
	);
	yield* say(
		`    cust-2 intact: ${bob.state.name} (${bob.state.email}) at v${bob.version}`,
	);

	const [totalRewrites] = yield* sql<{ readonly count: string }>`
		SELECT count(*)::text AS count FROM event_rewrites
	`;

	return {
		namesInEventsBefore,
		snapshotsBefore: snapshotsBefore.length,
		adoptedRewritten: adopted.rewritten,
		adoptedStale: adopted.stale,
		adoptedLeft: adopted.left.length,
		dispatchesSucceeded: dispatches.succeeded,
		dispatchesFailed: dispatches.failed,
		namesInEventsAfter,
		snapshotsAfterAdopt: Number(snapshotsAfter?.count ?? -1),
		rewriteRecordsAfterAdopt: rewriteRows.length,
		rewritesHoldPlaintext,
		beforeRebuildCount: beforeRebuild.length,
		rebuildMatches,
		redactedCount: redacted.rewritten,
		cardInEvents,
		positionAndVersionKept,
		bobNote: bob.state.note,
		aliceErased:
			alice.state.name === "" &&
			alice.state.email === "erased@invalid.example" &&
			alice.version === 2,
		bobIntact:
			bob.state.name === "Bob Bramley" &&
			bob.state.email === "bob+2@example.com" &&
			bob.version === 3,
		remaining: verified.remaining.length,
		aliceFound,
		afterForgetCount: afterForget.length,
		aliceInRebuilt: afterForget.some((row) => row.id === "cust-1"),
		totalRewrites: Number(totalRewrites?.count ?? -1),
	};
});

const setup = Effect.gen(function* () {
	yield* installPgEventStore();
	yield* installPgCommandBus();
	yield* installPgSubscriptions();
	yield* installPgSubjectKeys();
	yield* installPgEventRewrites();
	yield* installPgErasure({ sources: [customerWithSnapshots] });
	yield* installSchema(READ_MODEL_SQL);

	return yield* Effect.scoped(program).pipe(Effect.provide(AppLayer));
});

Effect.runSync(checkExamplePolicy);

const result = await Effect.runPromise(
	Effect.scoped(setup).pipe(
		Effect.provide(layerExampleDatabase("example_pg_adopt")),
	),
);

if (
	!result.namesInEventsBefore ||
	result.snapshotsBefore !== 2 ||
	result.adoptedRewritten !== 8 ||
	result.adoptedStale.length !== 1 ||
	result.adoptedStale[0] !== "customers" ||
	result.adoptedLeft !== 0 ||
	result.dispatchesSucceeded !== 6 ||
	result.dispatchesFailed !== 0 ||
	result.namesInEventsAfter ||
	result.snapshotsAfterAdopt !== 0 ||
	result.rewriteRecordsAfterAdopt !== 8 ||
	result.rewritesHoldPlaintext ||
	result.beforeRebuildCount !== 10 ||
	!result.rebuildMatches ||
	result.redactedCount !== 1 ||
	result.cardInEvents ||
	result.aliceFound.length !== 0 ||
	!result.positionAndVersionKept ||
	result.bobNote !== null ||
	!result.aliceErased ||
	!result.bobIntact ||
	result.remaining !== 0 ||
	result.afterForgetCount !== 9 ||
	result.aliceInRebuilt ||
	result.totalRewrites !== 9
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}

// What it declares, described, and checked like the rest of its outcome.
expectDescribed(
	describeSystem({ name: "customers-adopted", sources: [customerSource] }),
	{
		aggregates: ["Customer"],
		personal: 3,
	},
);
