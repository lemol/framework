import { randomBytes } from "node:crypto";
/**
 * Forgetting a customer on Postgres: one `forget` appends a marker to the
 * log, destroys the customer's key, deletes their snapshots and closes the
 * request, and every read model follows the marker in log order.
 *
 *   bun examples/pg-forget/main.ts
 *   PG_DRIVER=bun bun examples/pg-forget/main.ts
 *
 * Shows: declared fields stored encrypted under their customer's key with one
 * line of wiring, `protect: encrypted()`, backed by `SubjectKeys` and
 * `layerPgSubjectKeys`. Two customers register and update their emails, each
 * getting a snapshot, a row in an inline read model (the directory, run by the
 * bus) and a row in one behind a checkpoint (the mailing list); the events and
 * snapshots tables never hold a name or an email. Halfway through,
 * `rewrapSubjectKeys` rotates the master key from `master-1` to `master-2`
 * without touching any event.
 *
 * Then the first customer asks to be erased: `requestErasure` opens the
 * request, their last email change lands while the mailing list is paused,
 * and `forget` runs. The directory loses the row in the forgetting
 * transaction; the mailing list loses it when it reaches the marker, after
 * applying the email change it had not seen yet. No snapshot, no load and no
 * read model still shows the customer, a write about them is refused with
 * `SubjectForgotten`, the request reads as met, `verifyForgotten` finds
 * nothing, `findPgValues` finds none of their values in any table, and the
 * other customer is whole.
 *
 * A third customer contests the accuracy of their data and asks for
 * processing to be restricted: `restrict` appends `SubjectRestricted`, both
 * read models flag the row, `SendOffer` fails with `ProcessingRestricted`
 * while `ChangeEmail` (allowed under restriction) still runs, and
 * `liftRestriction` restores `SendOffer` and clears the flag.
 *
 * Last, an address kept unique without being stored: claims of an address go
 * through a tagged store, tagged with a pseudonym of it — a keyed hash under
 * a key of its own, after trimming and lower-casing — marked as the
 * claimant's with `personalTag`. A second claim spelt another way is refused
 * by the conditional append; no table holds the address; forgetting the
 * first claimant deletes their tag, and the address is claimed again.
 */
import { checkPolicy, definePolicy } from "@lemol/framework/core";
import {
	type AggregateModel,
	decide,
	decideWorkflow,
	defineProjection,
	on,
	personal,
	personalTag,
} from "@lemol/framework/core";
import {
	type PgRepository,
	installPgEventStore,
	installSchema,
	makePgRepository,
	makePgTaggedEventStore,
} from "@lemol/framework/eventstore-pg";
import { describeSystem, recordedEvents } from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import {
	KeyWrap,
	Pseudonyms,
	type SubjectKeys,
	encrypted,
	layerLocalKeyWrap,
	layerPseudonyms,
	rewrapSubjectKeys,
} from "@lemol/framework/privacy";
import {
	findPgValues,
	installPgErasure,
	installPgSubjectKeys,
	layerPgSubjectKeys,
	makePgErasure,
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
import { expectMasked, publishBundle } from "../inspect";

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

const SendOffer = Schema.TaggedStruct("SendOffer", {
	id: Schema.String,
	offer: Schema.String,
});

const CustomerCommand = Schema.Union([
	RegisterCustomer,
	ChangeEmail,
	SendOffer,
]);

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

const OfferSent = Schema.TaggedStruct("OfferSent", {
	id: Schema.String,
	email,
	offer: Schema.String,
});

const CustomerEvent = Schema.Union([
	CustomerRegistered,
	EmailChanged,
	OfferSent,
]);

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
		case "OfferSent":
			return state;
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

	if (command._tag === "SendOffer") {
		return Result.succeed([
			{
				_tag: "OfferSent",
				id: command.id,
				email: state.email,
				offer: command.offer,
			},
		]);
	}

	return Result.succeed([
		{ _tag: "EmailChanged", id: command.id, email: command.email },
	]);
};

// The source states its subject once, and how its declared fields are kept.
const customerSource = {
	aggregateType: "Customer",
	events: Schema.toCodecJson(CustomerEvent),
	schemaVersion: 1,
	subject: "id",
	protect: encrypted(),
} as const;

/**
 * The source with its snapshots, as the repository and the erasure are given
 * it: the snapshots' codec is how `verifyForgotten` tells a snapshot of
 * erased values from one that still holds the customer.
 */
const customerWithSnapshots = {
	...customerSource,
	snapshots: { codec: CustomerState, schemaVersion: 1, every: 2 },
} as const;

// Who claimed an address. The address is declared and sealed like any
// field; the tag that keeps it unique is a pseudonym of it.
const EmailClaimed = Schema.TaggedStruct("EmailClaimed", {
	id: Schema.String,
	email,
});

const emailClaims = {
	aggregateType: "EmailClaim",
	events: Schema.toCodecJson(EmailClaimed),
	schemaVersion: 1,
	subject: "id",
	protect: encrypted(),
} as const;

// One key for the email namespace, no subject's: from configuration, like the
// master key. Kept for as long as a tag made under it has to be found.
const PseudonymsLive = layerPseudonyms({
	email: {
		normalize: ["trim", "lower-case"],
		keys: [
			{
				version: 1,
				key: Config.succeed(Redacted.make(randomBytes(32).toString("base64"))),
			},
		],
	},
}).pipe(Layer.orDie);

/** Claims the address for the customer, unless someone holds it already. */
const claimEmail = (id: string, address: string) =>
	Effect.gen(function* () {
		const pseudonyms = yield* Pseudonyms;
		const store = yield* makePgTaggedEventStore(emailClaims);
		const tag = pseudonyms.pseudonym("email", address);

		yield* decide(
			store,
			{
				query: { items: [{ tags: [tag] }] },
				initial: false,
				evolve: () => true,
			},
			(taken) =>
				taken
					? Effect.fail({ _tag: "EmailTaken" as const })
					: Effect.succeed([
							{
								event: { _tag: "EmailClaimed" as const, id, email: address },
								// The customer's: it goes when they are forgotten.
								tags: [personalTag(tag, id)],
							},
						]),
		);

		return tag;
	});

type CustomerRepository = PgRepository<string, Customer, CustomerEvent>;

const CustomerRepository = Context.Service<CustomerRepository>(
	"examples/CustomerRepository",
);

const CustomerRepositoryLive = Layer.effect(
	CustomerRepository,
	makePgRepository({
		...customerWithSnapshots,
		evolve: evolveCustomer,
		initial: initialCustomer,
	}),
);

const READ_MODELS_SQL = [
	`CREATE TABLE IF NOT EXISTS customer_directory (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  email TEXT NOT NULL,
  restricted BOOLEAN NOT NULL DEFAULT FALSE
)`,
	`CREATE TABLE IF NOT EXISTS mailing_list (
  id TEXT PRIMARY KEY,
  email TEXT NOT NULL,
  restricted BOOLEAN NOT NULL DEFAULT FALSE
)`,
];

const sqlClient = Effect.service(SqlClient);

// Inline: the bus applies it in each command's transaction, and `forget`,
// `restrict` and `liftRestriction` in their own.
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
	forget: (subject) =>
		Effect.flatMap(
			sqlClient,
			(sql) => sql`DELETE FROM customer_directory WHERE id = ${subject}`,
		),
	restrict: (subject) =>
		Effect.flatMap(
			sqlClient,
			(sql) =>
				sql`UPDATE customer_directory SET restricted = TRUE WHERE id = ${subject}`,
		),
	liftRestriction: (subject) =>
		Effect.flatMap(
			sqlClient,
			(sql) =>
				sql`UPDATE customer_directory SET restricted = FALSE WHERE id = ${subject}`,
		),
	reset: Effect.flatMap(sqlClient, (sql) => sql`TRUNCATE customer_directory`),
});

// Behind a checkpoint: it reaches each marker in log order, after every event
// before it.
const mailingList = defineProjection({
	name: "mailing_list",
	on: [
		on(customerSource, {
			CustomerRegistered: (event) =>
				Effect.flatMap(
					sqlClient,
					(sql) =>
						sql`INSERT INTO mailing_list (id, email) VALUES (${event.id}, ${event.email})`,
				),
			EmailChanged: (event) =>
				Effect.flatMap(
					sqlClient,
					(sql) =>
						sql`UPDATE mailing_list SET email = ${event.email} WHERE id = ${event.id}`,
				),
		}),
	],
	forget: (subject) =>
		Effect.flatMap(
			sqlClient,
			(sql) => sql`DELETE FROM mailing_list WHERE id = ${subject}`,
		),
	restrict: (subject) =>
		Effect.flatMap(
			sqlClient,
			(sql) =>
				sql`UPDATE mailing_list SET restricted = TRUE WHERE id = ${subject}`,
		),
	liftRestriction: (subject) =>
		Effect.flatMap(
			sqlClient,
			(sql) =>
				sql`UPDATE mailing_list SET restricted = FALSE WHERE id = ${subject}`,
		),
	reset: Effect.flatMap(sqlClient, (sql) => sql`TRUNCATE mailing_list`),
});

interface Row {
	readonly id: string;
	readonly name?: string;
	readonly email: string;
	readonly restricted: boolean;
}

const readDirectory = Effect.flatMap(
	sqlClient,
	(sql) =>
		sql<Row>`SELECT id, name, email, restricted FROM customer_directory ORDER BY id`,
);

const readMailingList = Effect.flatMap(
	sqlClient,
	(sql) => sql<Row>`SELECT id, email, restricted FROM mailing_list ORDER BY id`,
);

const formatRows = (rows: ReadonlyArray<Row>) =>
	rows
		.map((row) =>
			row.name === undefined
				? `${row.id} (${row.email})`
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
	SendOffer: decideWorkflow(model, SendOffer, (command) => command.id),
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
	makePgCommandBusLayer<
		CustomerCommand,
		CustomerError,
		CustomerRepository | SubjectKeys
	>({
		workflows,
		projections: [directory],
		allowWhenRestricted: ["ChangeEmail"],
	}).pipe(
		Layer.provideMerge(CustomerRepositoryLive),
		Layer.provideMerge(
			layerPgSubjectKeys({ cacheFor: "30 seconds" }).pipe(
				Layer.provideMerge(wrap),
			),
		),
	);

// Everything each customer gave, as they gave it: whole names and addresses,
// long enough that random ciphertext does not hold one by chance, as it
// might "Bob".
const aliceGave = [
	"Alice Liddell",
	"alice@example.com",
	"alice+2@example.com",
	"alice+3@example.com",
];

const bobGave = ["Bob Marley", "bob@example.com", "bob+2@example.com"];

const holdsAlice = (rows: ReadonlyArray<Row>) =>
	rows.some((row) => row.id === "cust-1");

const phaseBeforeRotation = Effect.gen(function* () {
	const sql = yield* SqlClient;
	const bus = yield* Effect.service(Bus);
	const customers = yield* Effect.service(CustomerRepository);
	const mailing = yield* makePgProjector(mailingList);

	yield* say(
		"1. Two customers, their names and emails sealed under SubjectKeys (master-1)",
	);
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

	// Loading after 2 events writes a sealed snapshot for each customer.
	yield* customers.load("cust-1");
	yield* customers.load("cust-2");
	yield* mailing.catchUp;

	const directoryBefore = yield* readDirectory;
	const mailingBefore = yield* readMailingList;

	yield* say(`    directory (inline): ${formatRows(directoryBefore)}`);
	yield* say(`    mailing list (behind): ${formatRows(mailingBefore)}`);

	const rawEvents = yield* sql<{ readonly global_seq: string }>`
		SELECT global_seq::text FROM events ORDER BY global_seq
	`;

	const rawSnapshots = yield* sql<{ readonly aggregate_id: string }>`
		SELECT aggregate_id FROM snapshots ORDER BY aggregate_id
	`;

	// The read models hold them, as they should; the log and snapshots do not.
	const plaintextInStore =
		(yield* findPgValues([...aliceGave, ...bobGave], {
			tables: ["events", "snapshots"],
		})).length > 0;

	yield* say(
		`    ${rawEvents.length} events, ${rawSnapshots.length} snapshots, plaintext in store: ${plaintextInStore}`,
	);

	yield* say("2. Rotate the master key without rewriting any event");

	const from = yield* KeyWrap;
	const to = yield* Effect.provide(Effect.service(KeyWrap), Master2Wrap);
	const rotation = yield* rewrapSubjectKeys({ from, to });

	yield* say(
		`    rewrapped ${rotation.rewrapped} keys from ${from.masterKeyId} to ${to.masterKeyId}`,
	);

	return {
		plaintextInStore,
		eventCountBefore: rawEvents.length,
		snapshotCountBefore: rawSnapshots.length,
		directoryBeforeCount: directoryBefore.length,
		mailingBeforeCount: mailingBefore.length,
		rewrappedCount: rotation.rewrapped,
	};
});

const phaseAfterRotation = Effect.gen(function* () {
	const sql = yield* SqlClient;
	const bus = yield* Effect.service(Bus);
	const customers = yield* Effect.service(CustomerRepository);
	const mailing = yield* makePgProjector(mailingList);

	const erasure = yield* makePgErasure({
		sources: [customerWithSnapshots, emailClaims],
		projections: [directory],
	});

	// A view of the same log without snapshots: the forgotten customer's
	// events themselves read as erased.
	const customersEventsOnly = yield* makePgRepository({
		...customerSource,
		evolve: evolveCustomer,
		initial: initialCustomer,
	});

	const bobBefore = yield* customers.load("cust-2");

	yield* say(
		`    master-2 opens ${bobBefore.state.name} (${bobBefore.state.email})`,
	);

	yield* say("3. cust-1 asks to be erased; their last change lands first");
	yield* erasure.requestErasure("cust-1");
	yield* bus.dispatch({
		_tag: "ChangeEmail",
		id: "cust-1",
		email: "alice+3@example.com",
	});

	const open = yield* erasure.erasureRequests({ status: "open" });

	yield* say(`    open requests: ${open.map((entry) => entry.subject)}`);

	yield* say("4. forget cust-1: one transaction, one marker in the log");

	const forgotten = yield* erasure.forget("cust-1", {
		reason: "erasure request 2026-118",
		actor: "dpo-2",
	});

	const snapshotsOfAlice = yield* sql<{ readonly count: string }>`
		SELECT count(*)::text AS count FROM snapshots WHERE aggregate_id = 'cust-1'
	`;

	const directoryAfter = yield* readDirectory;

	yield* say(
		`    marker appended: ${forgotten.appended}, snapshots deleted: ${forgotten.snapshotsDeleted}`,
	);
	yield* say(
		`    directory, in the same transaction: ${formatRows(directoryAfter)}`,
	);

	// The paused mailing list catches up: the email change, then the marker.
	yield* mailing.catchUp;

	const mailingAfter = yield* readMailingList;

	yield* say(`    mailing list, at the marker: ${formatRows(mailingAfter)}`);

	yield* say(
		"5. cust-1 loads erased, a write about it is refused; cust-2 is whole",
	);

	const fromLoad = yield* customers.load("cust-1");
	const fromEvents = yield* customersEventsOnly.load("cust-1");
	const write = yield* Effect.result(
		bus.dispatch({
			_tag: "ChangeEmail",
			id: "cust-1",
			email: "alice+4@example.com",
		}),
	);

	const bob = yield* customers.load("cust-2");

	const writeError = Result.isFailure(write)
		? (write.failure as { readonly _tag?: string })._tag
		: undefined;

	yield* say(
		`    cust-1 loads erased: (${fromLoad.state.name}, ${fromLoad.state.email}) at v${fromLoad.version}`,
	);
	yield* say(`    a new email for cust-1 is refused: ${writeError}`);
	yield* say(
		`    cust-2 whole: ${bob.state.name} (${bob.state.email}) at v${bob.version}`,
	);

	yield* say("6. The evidence: the ledger and what remains");

	const stillOpen = yield* erasure.erasureRequests({ status: "open" });
	const met = yield* erasure.erasureRequests({ status: "met" });
	const verified = yield* erasure.verifyForgotten("cust-1");
	// Every table of the schema, the read models among them.
	const aliceFound = yield* findPgValues(aliceGave);
	const bobFound = yield* findPgValues(bobGave);

	yield* say(
		`    open: ${stillOpen.length}, met: ${met.map((entry) => entry.subject)}, remaining: ${verified.remaining.length}`,
	);
	yield* say(
		`    Alice's values in any table: ${aliceFound.length}; Bob's: ${new Set(bobFound.map((found) => found.table)).size} tables`,
	);

	yield* say(
		"7. cust-3 is restricted: SendOffer is refused, ChangeEmail runs, then lifted",
	);

	yield* bus.dispatch({
		_tag: "RegisterCustomer",
		id: "cust-3",
		name: "Carol",
		email: "carol@example.com",
	});
	yield* erasure.restrict("cust-3", {
		reason: "accuracy contested",
		actor: "dpo-2",
	});

	const carolRestrictedStatus = yield* erasure.subjectStatus("cust-3");
	const refusedOffer = yield* Effect.result(
		bus.dispatch({ _tag: "SendOffer", id: "cust-3", offer: "SPRING20" }),
	);

	const offerError = Result.isFailure(refusedOffer)
		? (refusedOffer.failure as { readonly _tag?: string })._tag
		: undefined;

	// Correcting the contested email is allowed under restriction.
	yield* bus.dispatch({
		_tag: "ChangeEmail",
		id: "cust-3",
		email: "carol+corrected@example.com",
	});

	yield* mailing.catchUp;

	const dirWhileRestricted = yield* readDirectory;
	const mailWhileRestricted = yield* readMailingList;

	const carolFlagged =
		dirWhileRestricted.find((row) => row.id === "cust-3")?.restricted ===
			true &&
		mailWhileRestricted.find((row) => row.id === "cust-3")?.restricted === true;

	yield* say(
		`    cust-3 status: ${carolRestrictedStatus}, SendOffer refused: ${offerError}, flagged in read models: ${carolFlagged}`,
	);

	yield* erasure.liftRestriction("cust-3", {
		reason: "corrected",
		actor: "dpo-2",
	});

	const carolRestoredStatus = yield* erasure.subjectStatus("cust-3");

	// Lifting restores SendOffer and clears the read model flag.
	yield* bus.dispatch({ _tag: "SendOffer", id: "cust-3", offer: "SPRING20" });
	yield* mailing.catchUp;
	yield* mailing.rebuild;

	const rebuilt = yield* readMailingList;
	const dirAfterLift = yield* readDirectory;

	const carolCleared =
		dirAfterLift.find((row) => row.id === "cust-3")?.restricted === false &&
		rebuilt.find((row) => row.id === "cust-3")?.restricted === false;

	yield* say(
		`    cust-3 restored: ${carolRestoredStatus}, flag cleared after rebuild: ${carolCleared}`,
	);
	yield* say(`    rebuilt mailing list: ${formatRows(rebuilt)}`);

	yield* say(
		"8. An address kept unique by a pseudonymous tag, freed when its holder is forgotten",
	);

	const daveTag = yield* claimEmail("cust-4", "dave@example.org");
	const refusedClaim = yield* Effect.result(
		claimEmail("cust-5", "  Dave@Example.ORG "),
	);

	const claimError = Result.isFailure(refusedClaim)
		? (refusedClaim.failure as { readonly _tag?: string })._tag
		: undefined;

	const addressStored =
		(yield* findPgValues(["dave@example.org", "Dave@Example.ORG"])).length > 0;

	yield* say(`    tag: ${daveTag.replace(/\..*/, ".…")}`);
	yield* say(
		`    a second claim, spelt another way, is refused: ${claimError}; address stored: ${addressStored}`,
	);

	const daveForgotten = yield* erasure.forget("cust-4", {
		reason: "erasure request 2026-131",
		actor: "dpo-2",
	});

	const tagsLeft = yield* sql<{ readonly count: string }>`
		SELECT count(*)::text AS count FROM events_tags WHERE tag = ${daveTag}
	`;

	// Forgotten, and before anyone claims the address again: in no table.
	const daveFound = yield* findPgValues([
		"dave@example.org",
		"Dave@Example.ORG",
	]);

	const reclaimed = yield* Effect.result(
		claimEmail("cust-5", "  Dave@Example.ORG "),
	);

	yield* say(
		`    cust-4 forgotten, tags deleted: ${daveForgotten.tagsDeleted}, address in any table: ${daveFound.length > 0}; claimed again by cust-5: ${Result.isSuccess(reclaimed)}`,
	);

	const erased = (customer: Customer) =>
		customer.name === "" && customer.email === "erased@invalid.example";

	// The run as a recording, read from the tables: the requests and what met
	// them, the keys destroyed, the restriction placed and lifted, and every
	// declared value by its standing — erased where the key is gone, sealed
	// where it is kept.
	const recording = yield* exportRecording({
		system: "customers-pg",
		title: "Forgotten, restricted and corrected on Postgres",
		sources: [customerWithSnapshots, emailClaims],
		consumers: { customer_directory: "projection", mailing_list: "projection" },
	});

	const description = describeSystem({
		name: "customers-pg",
		sources: [customerWithSnapshots, emailClaims],
		projections: [
			{ projection: directory, runs: "inline" },
			{ projection: mailingList, runs: "checkpoint" },
		],
	});

	expectMasked(recording, [
		"Alice Liddell",
		"Bob Marley",
		"bob+2@example.com",
		"dave@example.org",
	]);
	publishBundle("customers-pg", description, [recording]);

	const told = (op: string) =>
		recording.entries.filter(
			(entry) => entry.kind === "privacy" && entry.op === op,
		).length;

	return {
		inspected: {
			keysDestroyed: told("key-destroyed"),
			erasedEvents: recordedEvents(recording).filter((event) =>
				JSON.stringify(event.payload).includes('"state":"erased"'),
			).length,
			sealedEvents: recordedEvents(recording).filter((event) =>
				JSON.stringify(event.payload).includes('"state":"sealed"'),
			).length,
		},
		requestOpened: open.some((entry) => entry.subject === "cust-1"),
		appended: forgotten.appended,
		snapshotsDeleted: forgotten.snapshotsDeleted,
		snapshotsOfAlice: Number(snapshotsOfAlice[0]?.count ?? -1),
		directoryAfter: formatRows(directoryAfter),
		directoryHoldsAlice: holdsAlice(directoryAfter),
		mailingHoldsAlice: holdsAlice(mailingAfter),
		mailingAfter: formatRows(mailingAfter),
		loadErased: erased(fromLoad.state) && fromLoad.version === 3,
		eventsErased: erased(fromEvents.state) && fromEvents.version === 3,
		writeForgotten: writeError === "SubjectForgotten",
		bobWhole:
			bob.state.name === "Bob Marley" &&
			bob.state.email === "bob+2@example.com" &&
			bob.version === 2,
		requestMet:
			stillOpen.length === 0 &&
			met.length === 1 &&
			met[0]?.forgottenAt !== undefined,
		remaining: verified.remaining.length,
		aliceFound,
		bobTables: new Set(bobFound.map((found) => found.table)).size,
		rebuilt: formatRows(rebuilt),
		carolRestrictedStatus,
		offerError,
		carolFlagged,
		carolRestoredStatus,
		carolCleared,
		daveTagShape: /^email:p1\.[A-Za-z0-9_-]{22}$/.test(daveTag),
		claimError,
		addressStored,
		daveTagsDeleted: daveForgotten.tagsDeleted,
		daveTagsLeft: Number(tagsLeft[0]?.count ?? -1),
		reclaimed: Result.isSuccess(reclaimed),
		daveFound,
	};
});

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
	yield* installPgEventStore();
	yield* installPgCommandBus();
	yield* installPgSubscriptions();
	yield* installPgSubjectKeys();
	yield* installPgErasure({ sources: [customerWithSnapshots, emailClaims] });
	yield* installSchema(READ_MODELS_SQL);

	const before = yield* Effect.scoped(phaseBeforeRotation).pipe(
		Effect.provide(makeAppLayer(Master1Wrap)),
	);

	const after = yield* Effect.scoped(phaseAfterRotation).pipe(
		Effect.provide(makeAppLayer(Master2Wrap)),
		Effect.provide(PseudonymsLive),
	);

	return { ...before, ...after };
});

Effect.runSync(checkExamplePolicy);

const result = await Effect.runPromise(
	Effect.scoped(program).pipe(
		Effect.provide(layerExampleDatabase("example_pg_forget")),
	),
);

if (
	result.inspected.keysDestroyed !== 2 ||
	result.inspected.erasedEvents === 0 ||
	result.inspected.sealedEvents === 0
) {
	throw new Error(`Unexpected recording: ${JSON.stringify(result.inspected)}`);
}

if (
	result.plaintextInStore ||
	result.eventCountBefore !== 4 ||
	result.snapshotCountBefore !== 2 ||
	result.directoryBeforeCount !== 2 ||
	result.mailingBeforeCount !== 2 ||
	result.rewrappedCount !== 2 ||
	!result.requestOpened ||
	!result.appended ||
	result.snapshotsDeleted !== 1 ||
	result.snapshotsOfAlice !== 0 ||
	result.directoryHoldsAlice ||
	result.directoryAfter !== "cust-2 (Bob Marley, bob+2@example.com)" ||
	result.mailingHoldsAlice ||
	result.mailingAfter !== "cust-2 (bob+2@example.com)" ||
	!result.loadErased ||
	!result.eventsErased ||
	!result.writeForgotten ||
	!result.bobWhole ||
	!result.requestMet ||
	result.remaining !== 0 ||
	result.aliceFound.length !== 0 ||
	result.bobTables === 0 ||
	result.rebuilt !==
		"cust-2 (bob+2@example.com), cust-3 (carol+corrected@example.com)" ||
	result.carolRestrictedStatus !== "restricted" ||
	result.offerError !== "ProcessingRestricted" ||
	!result.carolFlagged ||
	result.carolRestoredStatus !== "active" ||
	!result.carolCleared ||
	!result.daveTagShape ||
	result.claimError !== "EmailTaken" ||
	result.addressStored ||
	result.daveTagsDeleted !== 1 ||
	result.daveTagsLeft !== 0 ||
	!result.reclaimed ||
	result.daveFound.length !== 0
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}
