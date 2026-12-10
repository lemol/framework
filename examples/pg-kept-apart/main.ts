/**
 * Keeping customers' names and emails out of the log on Postgres: the
 * customers of `examples/pg-forget`, with their declared fields kept apart
 * instead of encrypted. One is corrected in place, the other forgotten.
 *
 *   bun examples/pg-kept-apart/main.ts
 *   PG_DRIVER=bun bun examples/pg-kept-apart/main.ts
 *
 * Shows: `protect: keptApart()` over the same declarations as `encrypted()`,
 * backed by `layerPgKeptValues` and the `personal_values` table. Each event's
 * declared values go to a row of that table in the append's transaction, and
 * the stored payload holds a reference in their place: the events table never
 * holds a name or an email. No key is made, and no `SubjectKeys` is provided.
 *
 * Then the first customer's name is corrected (GDPR Art. 16): `correct`
 * updates every row holding it, deletes the customer's snapshot and appends a
 * `SubjectCorrected` marker that names what was addressed, never the value.
 * The directory, inline, follows in the correcting transaction; the mailing
 * list, behind a checkpoint, follows at the marker. The old name is in no
 * table afterwards.
 *
 * The second customer asks to be erased: `forget` deletes their rows of the
 * values table in the same transaction as its marker, the load reads the
 * erased values, a write about them is refused with `SubjectForgotten`, both
 * read models drop them, and a rebuild of the mailing list keeps the
 * correction and leaves the forgotten customer out.
 */
import { checkPolicy, definePolicy } from "@lemol/framework/core";
import {
	type AggregateModel,
	type SubjectCorrectedEvent,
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
import { describeSystem } from "@lemol/framework/inspect";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import { KeptValues, keptApart } from "@lemol/framework/privacy";
import {
	findPgValues,
	installPgErasure,
	installPgKeptValues,
	layerPgKeptValues,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Context, Effect, Layer, Result, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { say } from "../bank/domain";
import { layerExampleDatabase } from "../bank/pg";
import { expectDescribed } from "../inspect";

// Commands and events for a small customer directory, as in pg-forget.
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

// The same declarations as under encryption: only the protection changes.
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

// The snapshot declares the same fields, so its values are kept apart too.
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

	if (!state.registered) {
		return Result.fail({ _tag: "CustomerNotFound", id: state.id });
	}

	return Result.succeed([
		{ _tag: "EmailChanged", id: command.id, email: command.email },
	]);
};

// Declared fields go to `personal_values`; the log keeps references.
const customerSource = {
	aggregateType: "Customer",
	events: Schema.toCodecJson(CustomerEvent),
	schemaVersion: 1,
	subject: "id",
	protect: keptApart(),
} as const;

const customerWithSnapshots = {
	...customerSource,
	snapshots: { codec: CustomerState, schemaVersion: 1, every: 2 },
} as const;

type CustomerRepository = PgRepository<string, Customer, CustomerEvent>;

const CustomerRepository = Context.Service<CustomerRepository>(
	"examples/KeptCustomerRepository",
);

const makeCustomerRepository = makePgRepository({
	...customerWithSnapshots,
	evolve: evolveCustomer,
	initial: initialCustomer,
});

const READ_MODELS_SQL = [
	`CREATE TABLE IF NOT EXISTS customer_directory (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  email TEXT NOT NULL
)`,
	`CREATE TABLE IF NOT EXISTS mailing_list (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL
)`,
];

const sqlClient = Effect.service(SqlClient);

/**
 * A `SubjectCorrected` marker holds no value, so a read model that keeps a
 * corrected field loads the subject again and writes what it reads now.
 */
const reloadName = (table: string) => (subject: string) =>
	Effect.gen(function* () {
		const sql = yield* SqlClient;
		const customers = yield* CustomerRepository;
		const loaded = yield* customers.load(subject);

		yield* sql`UPDATE ${sql(table)} SET name = ${loaded.state.name} WHERE id = ${subject}`;
	});

// Inline: the bus applies it in each command's transaction, and `correct`
// and `forget` in their own.
const directory = defineProjection({
	name: "customer_directory",
	on: [
		on(customerSource, {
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
		}),
	],
	correct: (subject: string, _correction: SubjectCorrectedEvent) =>
		reloadName("customer_directory")(subject),
	forget: (subject) =>
		Effect.flatMap(
			sqlClient,
			(sql) => sql`DELETE FROM customer_directory WHERE id = ${subject}`,
		),
	reset: Effect.flatMap(sqlClient, (sql) => sql`TRUNCATE customer_directory`),
});

// Behind a checkpoint: it reaches each marker in log order, after every event
// before it, and at the same place in a rebuild.
const mailingList = defineProjection({
	name: "mailing_list",
	on: [
		on(customerSource, {
			CustomerRegistered: (event) =>
				Effect.flatMap(
					sqlClient,
					(sql) =>
						sql`INSERT INTO mailing_list (id, name) VALUES (${event.id}, ${event.name})`,
				),
		}),
	],
	correct: (subject: string, _correction: SubjectCorrectedEvent) =>
		reloadName("mailing_list")(subject),
	forget: (subject) =>
		Effect.flatMap(
			sqlClient,
			(sql) => sql`DELETE FROM mailing_list WHERE id = ${subject}`,
		),
	reset: Effect.flatMap(sqlClient, (sql) => sql`TRUNCATE mailing_list`),
});

interface Row {
	readonly id: string;
	readonly name: string;
	readonly email?: string;
}

const readDirectory = Effect.flatMap(
	sqlClient,
	(sql) => sql<Row>`SELECT id, name, email FROM customer_directory ORDER BY id`,
);

const readMailingList = Effect.flatMap(
	sqlClient,
	(sql) => sql<Row>`SELECT id, name FROM mailing_list ORDER BY id`,
);

const formatRows = (rows: ReadonlyArray<Row>) =>
	rows
		.map((row) =>
			row.email === undefined
				? `${row.id} (${row.name})`
				: `${row.id} (${row.name}, ${row.email})`,
		)
		.join(", ");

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

// The values table goes through the events' own client, so its rows commit
// with them; that is all `keptApart()` needs.
const KeptValuesLive = layerPgKeptValues();

const AppLayer = makePgCommandBusLayer<
	CustomerCommand,
	CustomerError,
	CustomerRepository | KeptValues
>({
	workflows,
	projections: [directory],
}).pipe(
	Layer.provideMerge(Layer.effect(CustomerRepository, makeCustomerRepository)),
	Layer.provideMerge(KeptValuesLive),
);

// What each customer gave, as they gave it: whole names and addresses, long
// enough that a random reference does not hold one by chance, as it might
// "Bob".
const aliceGave = ["Alice Liddell", "alice@example.com", "alice+2@example.com"];

const bobGave = [
	"Bob Marley",
	"bob@example.com",
	"bob+2@example.com",
	"bob+3@example.com",
];

const checkExamplePolicy = (() => {
	const policy = definePolicy({
		categories: {
			name: { protection: "kept-apart" },
			contact: { protection: "kept-apart" },
		},
	});

	return checkPolicy(policy, { sources: [customerWithSnapshots] });
})();

const program = Effect.gen(function* () {
	const sql = yield* SqlClient;
	const bus = yield* Effect.service(Bus);
	const customers = yield* CustomerRepository;
	const mailing = yield* makePgProjector(mailingList);

	const erasure = yield* makePgErasure({
		sources: [customerWithSnapshots],
		projections: [directory],
	});

	yield* say("1. Two customers; their names and emails kept apart");
	yield* bus.dispatch({
		_tag: "RegisterCustomer",
		id: "cust-1",
		name: "Alice Liddell",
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
		name: "Bob Marley",
		email: "bob@example.com",
	});
	yield* bus.dispatch({
		_tag: "ChangeEmail",
		id: "cust-2",
		email: "bob+2@example.com",
	});

	// Loading after 2 events writes a snapshot, its values kept apart too.
	yield* customers.load("cust-1");
	yield* customers.load("cust-2");
	yield* mailing.catchUp;

	const rawEvents = yield* sql<{ readonly payload: string }>`
		SELECT payload::text AS payload FROM events ORDER BY global_seq
	`;

	const inEvents = yield* findPgValues([...aliceGave, ...bobGave], {
		tables: ["events"],
	});

	const [values] = yield* sql<{ readonly count: string }>`
		SELECT count(*)::text AS count FROM personal_values
	`;

	const eventsHoldPersonal = inEvents.length > 0;

	yield* say(`    the first event as stored: ${rawEvents[0]?.payload}`);
	yield* say(
		`    names or emails in the events table: ${eventsHoldPersonal ? "some" : "none"}; rows in personal_values: ${values?.count}`,
	);

	yield* say("2. cust-1 has their name corrected, everywhere it is held");

	const corrected = yield* erasure.correct("cust-1", {
		category: "name",
		value: "Ada King",
		reason: "rectification request 2026-204",
		actor: "dpo-2",
	});

	const directoryAfterCorrect = yield* readDirectory;

	yield* say(
		`    ${corrected.fieldsUpdated} field updated in ${corrected.rowsUpdated} row, ${corrected.snapshotsDeleted} snapshot deleted`,
	);
	yield* say(
		`    directory, in the same transaction: ${formatRows(directoryAfterCorrect)}`,
	);

	const [marker] = yield* sql<{ readonly payload: string }>`
		SELECT payload::text AS payload FROM events
		WHERE event_type = 'SubjectCorrected'
	`;

	yield* say(`    the marker, with no value in it: ${marker?.payload}`);

	// The mailing list, paused across the correction, follows at the marker.
	yield* mailing.catchUp;

	const mailingAfterCorrect = yield* readMailingList;

	yield* say(
		`    mailing list, at the marker: ${formatRows(mailingAfterCorrect)}`,
	);

	yield* say("3. cust-2 asks to be erased; their last change lands first");
	yield* erasure.requestErasure("cust-2");
	yield* bus.dispatch({
		_tag: "ChangeEmail",
		id: "cust-2",
		email: "bob+3@example.com",
	});

	const forgotten = yield* erasure.forget("cust-2", {
		reason: "erasure request 2026-118",
		actor: "dpo-2",
	});

	const [rowsOfBob] = yield* sql<{ readonly count: string }>`
		SELECT count(*)::text AS count FROM personal_values WHERE subject = 'cust-2'
	`;

	const directoryAfterForget = yield* readDirectory;

	yield* say(
		`    marker appended: ${forgotten.appended}, rows of cust-2 left: ${rowsOfBob?.count}`,
	);
	yield* say(`    directory after forget: ${formatRows(directoryAfterForget)}`);

	// The paused mailing list catches up: the email change, then the erasure.
	yield* mailing.catchUp;

	const mailingAfter = yield* readMailingList;

	yield* say(
		`    mailing list, at the erasure marker: ${formatRows(mailingAfter)}`,
	);

	yield* say("4. What a load reads now");

	const ada = yield* customers.load("cust-1");
	const bob = yield* customers.load("cust-2");
	const write = yield* Effect.result(
		bus.dispatch({
			_tag: "ChangeEmail",
			id: "cust-2",
			email: "bob+4@example.com",
		}),
	);

	const writeError = Result.isFailure(write)
		? (write.failure as { readonly _tag?: string })._tag
		: undefined;

	yield* say(
		`    cust-1 loads corrected: ${ada.state.name} (${ada.state.email})`,
	);
	yield* say(
		`    cust-2 loads erased: (${bob.state.name}, ${bob.state.email}) at v${bob.version}`,
	);
	yield* say(`    a new email for cust-2 is refused: ${writeError}`);

	yield* say("5. A rebuild keeps the correction and leaves the erasure");
	yield* mailing.rebuild;

	const rebuilt = yield* readMailingList;
	// Every table of the schema, the read models among them.
	const oldNameAnywhere = (yield* findPgValues(["Alice Liddell"])).length > 0;
	const bobAnywhere = (yield* findPgValues(bobGave)).length > 0;

	const newNameInLog =
		(yield* findPgValues(["Ada King"], { tables: ["events", "snapshots"] }))
			.length > 0;

	yield* say(`    rebuilt mailing list: ${formatRows(rebuilt)}`);
	yield* say(
		`    old name in any table: ${oldNameAnywhere}; cust-2 in any table: ${bobAnywhere}`,
	);
	yield* say(`    new name in the events or snapshots: ${newNameInLog}`);

	const verified = yield* erasure.verifyForgotten("cust-2");

	return {
		eventsHoldPersonal,
		eventCount: rawEvents.length,
		valueRows: Number(values?.count ?? -1),
		fieldsUpdated: corrected.fieldsUpdated,
		directoryAfterCorrect: formatRows(directoryAfterCorrect),
		mailingAfterCorrect: formatRows(mailingAfterCorrect),
		markerHoldsValue: marker?.payload.includes("Ada") ?? true,
		appended: forgotten.appended,
		rowsOfBob: Number(rowsOfBob?.count ?? -1),
		directoryAfterForget: formatRows(directoryAfterForget),
		mailingAfter: formatRows(mailingAfter),
		adaCorrected:
			ada.state.name === "Ada King" &&
			ada.state.email === "alice+2@example.com",
		bobErased:
			bob.state.name === "" &&
			bob.state.email === "erased@invalid.example" &&
			bob.version === 3,
		writeError,
		rebuilt: formatRows(rebuilt),
		oldNameAnywhere,
		bobAnywhere,
		newNameInLog,
		remaining: verified.remaining.length,
	};
});

const setup = Effect.gen(function* () {
	yield* installPgEventStore();
	yield* installPgCommandBus();
	yield* installPgSubscriptions();
	yield* installPgKeptValues();
	yield* installPgErasure({ sources: [customerWithSnapshots] });
	yield* installSchema(READ_MODELS_SQL);

	return yield* Effect.scoped(program).pipe(Effect.provide(AppLayer));
});

Effect.runSync(checkExamplePolicy);

const result = await Effect.runPromise(
	Effect.scoped(setup).pipe(
		Effect.provide(layerExampleDatabase("example_pg_kept_apart")),
	),
);

if (
	result.eventsHoldPersonal ||
	result.eventCount !== 4 ||
	// One row per event and one per snapshot.
	result.valueRows !== 6 ||
	result.fieldsUpdated < 1 ||
	result.directoryAfterCorrect !==
		"cust-1 (Ada King, alice+2@example.com), cust-2 (Bob Marley, bob+2@example.com)" ||
	result.mailingAfterCorrect !== "cust-1 (Ada King), cust-2 (Bob Marley)" ||
	result.markerHoldsValue ||
	!result.appended ||
	result.rowsOfBob !== 0 ||
	result.directoryAfterForget !== "cust-1 (Ada King, alice+2@example.com)" ||
	result.mailingAfter !== "cust-1 (Ada King)" ||
	!result.adaCorrected ||
	!result.bobErased ||
	result.writeError !== "SubjectForgotten" ||
	result.rebuilt !== "cust-1 (Ada King)" ||
	result.oldNameAnywhere ||
	result.bobAnywhere ||
	result.newNameInLog ||
	result.remaining !== 0
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}

// What it declares, described, and checked like the rest of its outcome.
expectDescribed(
	describeSystem({ name: "customers-kept-apart", sources: [customerSource] }),
	{
		aggregates: ["Customer"],
		personal: 3,
	},
);
