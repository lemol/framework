/**
 * Forgetting a customer on Postgres by destroying one wrapped encryption key,
 * with no event rewritten, and rotating the master key halfway through.
 *
 *   bun examples/pg-forget/main.ts
 *   PG_DRIVER=bun bun examples/pg-forget/main.ts
 *
 * Shows: declared fields stored encrypted under their customer's key with one
 * line of wiring, `protect: encrypted()`, backed by `SubjectKeys` and
 * `layerPgSubjectKeys`. Two customers register and update their emails, each
 * getting a snapshot and a row in a read model; the events and snapshots
 * tables never hold a name or an email. Halfway through,
 * `rewrapSubjectKeys` rotates the master key from `master-1` to `master-2`
 * without touching any event, and a fresh runtime holding only `master-2`
 * reads both customers. Destroying one customer's key makes its declared
 * fields read as their erased values — its load still succeeds — while the
 * other customer is untouched. A rebuild of the read model, which skips
 * events with erased fields, leaves only the remaining customer.
 */
import { randomBytes } from "node:crypto";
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
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import {
	KeyWrap,
	SubjectKeys,
	encrypted,
	layerLocalKeyWrap,
	rewrapSubjectKeys,
} from "@lemol/framework/privacy";
import {
	installPgSubjectKeys,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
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

// Commands and events for a small customer directory.
const RegisterCustomer = Schema.TaggedStruct("RegisterCustomer", {
	id: Schema.String,
	name: Schema.String,
	email: Schema.String,
});

const ChangeEmail = Schema.TaggedStruct("ChangeEmail", {
	id: Schema.String,
	email: Schema.String,
});

const CustomerCommand = Schema.Union([RegisterCustomer, ChangeEmail]);
type CustomerCommand = Schema.Schema.Type<typeof CustomerCommand>;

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

const CustomerEvent = Schema.Union([CustomerRegistered, EmailChanged]);
type CustomerEvent = Schema.Schema.Type<typeof CustomerEvent>;

interface Customer {
	readonly id: string;
	readonly registered: boolean;
	readonly name: string;
	readonly email: string;
}

// The snapshot declares the same fields, so it is sealed the same way.
const CustomerState: Schema.Codec<Customer, Schema.Json> = Schema.toCodecJson(
	Schema.Struct({
		id: Schema.String,
		registered: Schema.Boolean,
		name,
		email,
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

	return state.registered
		? Result.succeed([
				{ _tag: "EmailChanged", id: command.id, email: command.email },
			])
		: Result.fail({ _tag: "CustomerNotFound", id: state.id });
};

// The source states its subject once, and how its declared fields are kept.
const customerSource = {
	aggregateType: "Customer",
	events: Schema.toCodecJson(CustomerEvent),
	schemaVersion: 1,
	subject: "id",
	protect: encrypted(),
} as const;

type CustomerRepository = PgRepository<string, Customer, CustomerEvent>;

const CustomerRepository = Context.Service<CustomerRepository>(
	"examples/CustomerRepository",
);

const CustomerRepositoryLive = Layer.effect(
	CustomerRepository,
	makePgRepository({
		...customerSource,
		evolve: evolveCustomer,
		initial: initialCustomer,
		snapshots: { codec: CustomerState, schemaVersion: 1, every: 2 },
	}),
);

const DIRECTORY_TABLE_SQL = `CREATE TABLE IF NOT EXISTS customer_directory (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  email TEXT NOT NULL
)`;

const sqlClient = Effect.service(SqlClient);

// Reads through the same protection; an event with erased fields is skipped.
const directory = defineProjection({
	name: "customer_directory",
	on: [
		on(
			customerSource,
			{
				CustomerRegistered: (event) =>
					Effect.flatMap(
						sqlClient,
						(sql) =>
							sql`INSERT INTO customer_directory (id, name, email) VALUES (${event.id}, ${event.name}, ${event.email})`,
					),
				EmailChanged: (event) =>
					Effect.flatMap(
						sqlClient,
						(sql) =>
							sql`UPDATE customer_directory SET email = ${event.email} WHERE id = ${event.id}`,
					),
			},
			{ erased: "skip" },
		),
	],
	reset: Effect.flatMap(sqlClient, (sql) => sql`TRUNCATE customer_directory`),
});

const readDirectory = Effect.flatMap(
	sqlClient,
	(sql) =>
		sql<{
			readonly id: string;
			readonly name: string;
			readonly email: string;
		}>`SELECT id, name, email FROM customer_directory ORDER BY id`,
);

const formatDirectory = (
	rows: ReadonlyArray<{
		readonly id: string;
		readonly name: string;
		readonly email: string;
	}>,
) => rows.map((row) => `${row.id} (${row.name}, ${row.email})`).join(", ");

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
};

const Bus = PgCommandBus<CustomerCommand, CustomerError>();

const masterKey1 = randomBytes(32).toString("base64");
const masterKey2 = randomBytes(32).toString("base64");

const Master1Wrap = layerLocalKeyWrap(
	Config.succeed(Redacted.make(masterKey1)),
	"master-1",
).pipe(Layer.orDie);

const Master2Wrap = layerLocalKeyWrap(
	Config.succeed(Redacted.make(masterKey2)),
	"master-2",
).pipe(Layer.orDie);

const makeAppLayer = (wrap: Layer.Layer<KeyWrap>) =>
	makePgCommandBusLayer<CustomerCommand, CustomerError, CustomerRepository>({
		workflows,
		projections: [],
	}).pipe(
		Layer.provideMerge(CustomerRepositoryLive),
		Layer.provideMerge(
			layerPgSubjectKeys({ cacheFor: "30 seconds" }).pipe(
				Layer.provideMerge(wrap),
			),
		),
	);

const holdsPlaintext = (rows: ReadonlyArray<{ readonly payload: string }>) =>
	rows.some(
		(row) =>
			row.payload.includes("Alice") ||
			row.payload.includes("Bob") ||
			row.payload.includes("example.com"),
	);

const phaseBeforeRotation = Effect.gen(function* () {
	const sql = yield* SqlClient;
	const bus = yield* Effect.service(Bus);
	const customers = yield* Effect.service(CustomerRepository);
	const projector = yield* makePgProjector(directory);

	yield* say(
		"1. Two customers, their names and emails sealed under SubjectKeys (master-1)",
	);
	yield* bus.dispatch({
		_tag: "RegisterCustomer",
		id: "cust-1",
		name: "Alice",
		email: "alice@example.com",
	});
	yield* bus.dispatch({
		_tag: "ChangeEmail",
		id: "cust-1",
		email: "alice+2@example.com",
	});
	yield* bus.dispatch({
		_tag: "RegisterCustomer",
		id: "cust-2",
		name: "Bob",
		email: "bob@example.com",
	});
	yield* bus.dispatch({
		_tag: "ChangeEmail",
		id: "cust-2",
		email: "bob+2@example.com",
	});

	// Loading after 2 events writes a sealed snapshot for each customer.
	const aliceBefore = yield* customers.load("cust-1");
	const bobBefore = yield* customers.load("cust-2");

	yield* projector.catchUp;

	const directoryBefore = yield* readDirectory;

	yield* say(`    directory: ${formatDirectory(directoryBefore)}`);

	const rawEvents = yield* sql<{ readonly payload: string }>`
		SELECT payload::text AS payload FROM events ORDER BY global_seq
	`;

	const rawSnapshots = yield* sql<{ readonly payload: string }>`
		SELECT payload::text AS payload FROM snapshots ORDER BY aggregate_id
	`;

	const plaintextInStore =
		holdsPlaintext(rawEvents) || holdsPlaintext(rawSnapshots);

	yield* say(
		`    ${rawEvents.length} events, ${rawSnapshots.length} snapshots, plaintext in store: ${plaintextInStore}`,
	);
	yield* say(`    a stored name: ${JSON.parse(rawEvents[0]!.payload).name}`);

	yield* say("2. Rotate master key without rewriting any event");

	const from = yield* KeyWrap;
	const to = yield* Effect.provide(Effect.service(KeyWrap), Master2Wrap);
	const rotation = yield* rewrapSubjectKeys({ from, to });

	const wrappedByRows = yield* sql<{ readonly wrapped_by: string }>`
		SELECT wrapped_by FROM subject_keys ORDER BY subject
	`;

	yield* say(
		`    rewrapped ${rotation.rewrapped} keys from ${from.masterKeyId} to ${to.masterKeyId}`,
	);

	return {
		aliceBefore: `${aliceBefore.state.name}:${aliceBefore.state.email}`,
		bobBefore: `${bobBefore.state.name}:${bobBefore.state.email}`,
		plaintextInStore,
		eventCountBefore: rawEvents.length,
		snapshotCountBefore: rawSnapshots.length,
		directoryBeforeCount: directoryBefore.length,
		rewrappedCount: rotation.rewrapped,
		allOnMaster2:
			wrappedByRows.length === 2 &&
			wrappedByRows.every((row) => row.wrapped_by === "master-2"),
	};
});

const phaseAfterRotation = Effect.gen(function* () {
	const sql = yield* SqlClient;
	const bus = yield* Effect.service(Bus);
	const customers = yield* Effect.service(CustomerRepository);
	const keys = yield* SubjectKeys;
	const projector = yield* makePgProjector(directory);

	// A second view of the same table without snapshots, so we can check that
	// the forgotten customer's events themselves read as erased too.
	const customersEventsOnly = yield* makePgRepository({
		...customerSource,
		evolve: evolveCustomer,
		initial: initialCustomer,
	});

	// Fresh runtime holding only master-2 still opens both customers.
	const aliceAfterRotate = yield* customers.load("cust-1");
	const bobAfterRotate = yield* customers.load("cust-2");

	yield* say(
		`    master-2 opens both: ${aliceAfterRotate.state.name} (${aliceAfterRotate.state.email}), ${bobAfterRotate.state.name} (${bobAfterRotate.state.email})`,
	);

	yield* say("3. Forget cust-1 by destroying its key (no event is rewritten)");
	yield* keys.destroy("cust-1");

	const cust1Status = yield* keys.status("cust-1");
	const directoryStillHasCopy = yield* readDirectory;

	yield* say(`    cust-1 key status: ${cust1Status.state}`);
	yield* say(
		`    existing read model still holds its copy: ${formatDirectory(directoryStillHasCopy)}`,
	);

	yield* say(
		"4. cust-1 loads with its erased values, a write about it is refused; cust-2 is intact",
	);

	const fromSnapshot = yield* customers.load("cust-1");
	const fromEvents = yield* customersEventsOnly.load("cust-1");
	const write = yield* Effect.result(
		bus.dispatch({
			_tag: "ChangeEmail",
			id: "cust-1",
			email: "alice+3@example.com",
		}),
	);

	const bobAfterForget = yield* customers.load("cust-2");

	const writeError = Result.isFailure(write)
		? (write.failure as { readonly _tag?: string })._tag
		: undefined;

	yield* say(
		`    cust-1 loads erased: (${fromSnapshot.state.name}, ${fromSnapshot.state.email}) from its snapshot, (${fromEvents.state.name}, ${fromEvents.state.email}) from its events`,
	);
	yield* say(`    a new email for cust-1 is refused: ${writeError}`);
	yield* say(
		`    cust-2 intact: ${bobAfterForget.state.name} (${bobAfterForget.state.email}) at v${bobAfterForget.version}`,
	);

	yield* say("5. Rebuild skips cust-1's erased events and keeps cust-2");
	yield* bus.dispatch({
		_tag: "ChangeEmail",
		id: "cust-2",
		email: "bob+new@example.com",
	});
	yield* projector.rebuild;

	const directoryAfter = yield* readDirectory;
	const eventCountAfter = yield* sql<{ readonly count: string }>`
		SELECT count(*)::text AS count FROM events
	`;

	yield* say(`    rebuilt directory: ${formatDirectory(directoryAfter)}`);

	const erased = (customer: Customer) =>
		customer.name === "" && customer.email === "erased@invalid.example";

	return {
		openedUnderMaster2:
			aliceAfterRotate.state.email === "alice+2@example.com" &&
			bobAfterRotate.state.email === "bob+2@example.com",
		cust1Destroyed: cust1Status.state === "destroyed",
		directoryStillHasAlice: directoryStillHasCopy.some(
			(row) => row.id === "cust-1",
		),
		snapshotErased: erased(fromSnapshot.state) && fromSnapshot.version === 2,
		eventsErased: erased(fromEvents.state) && fromEvents.version === 2,
		writeForgotten: writeError === "SubjectForgotten",
		bobIntact:
			bobAfterForget.state.name === "Bob" &&
			bobAfterForget.state.email === "bob+2@example.com" &&
			bobAfterForget.version === 2,
		eventCountAfter: Number(eventCountAfter[0]?.count ?? 0),
		directoryAfter: formatDirectory(directoryAfter),
	};
});

const program = Effect.gen(function* () {
	yield* installPgEventStore();
	yield* installPgCommandBus();
	yield* installPgSubscriptions();
	yield* installPgSubjectKeys();
	yield* installSchema([DIRECTORY_TABLE_SQL]);

	const before = yield* Effect.scoped(phaseBeforeRotation).pipe(
		Effect.provide(makeAppLayer(Master1Wrap)),
	);

	const after = yield* Effect.scoped(phaseAfterRotation).pipe(
		Effect.provide(makeAppLayer(Master2Wrap)),
	);

	return { ...before, ...after };
});

const result = await Effect.runPromise(
	Effect.scoped(program).pipe(
		Effect.provide(layerExampleDatabase("example_pg_forget")),
	),
);

if (
	result.aliceBefore !== "Alice:alice+2@example.com" ||
	result.bobBefore !== "Bob:bob+2@example.com" ||
	result.plaintextInStore ||
	result.eventCountBefore !== 4 ||
	result.snapshotCountBefore !== 2 ||
	result.directoryBeforeCount !== 2 ||
	result.rewrappedCount !== 2 ||
	!result.allOnMaster2 ||
	!result.openedUnderMaster2 ||
	!result.cust1Destroyed ||
	!result.directoryStillHasAlice ||
	!result.snapshotErased ||
	!result.eventsErased ||
	!result.writeForgotten ||
	!result.bobIntact ||
	result.eventCountAfter !== 5 ||
	result.directoryAfter !== "cust-2 (Bob, bob+new@example.com)"
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}
