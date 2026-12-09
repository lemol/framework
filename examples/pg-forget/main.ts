/**
 * Forgetting a customer on Postgres by deleting one encryption key, with no
 * event rewritten.
 *
 *   bun examples/pg-forget/main.ts
 *   PG_DRIVER=bun bun examples/pg-forget/main.ts
 *
 * Shows: a WebCrypto AES-GCM payload transform keeping one key per customer in
 * `subject_keys`. Two customers register and update their emails, each getting
 * an encrypted snapshot and a row in a read model. Deleting one customer's key
 * makes both its events and its snapshot unreadable (`SubjectForgotten`), while
 * the other customer is untouched. Rebuilding the read model skips the
 * forgotten customer's events and leaves only the remaining customer behind.
 */
import {
	type AggregateModel,
	type DataError,
	type Forgotten,
	type PayloadContext,
	type PayloadTransform,
	decideWorkflow,
	defineProjection,
	forgotten,
	isSubjectForgotten,
	on,
	personal,
	serializationError,
	storageError,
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
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Context, Effect, Layer, Predicate, Result, Schema } from "effect";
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

const CustomerRegistered = Schema.TaggedStruct("CustomerRegistered", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
	email: personal(Schema.String, { category: "contact", erased: "" }),
});

const EmailChanged = Schema.TaggedStruct("EmailChanged", {
	id: Schema.String,
	email: personal(Schema.String, { category: "contact", erased: "" }),
});

const CustomerEvent = Schema.Union([CustomerRegistered, EmailChanged]);
type CustomerEvent = Schema.Schema.Type<typeof CustomerEvent>;

const CustomerEventCodec: Schema.Codec<CustomerEvent, Schema.Json> =
	Schema.toCodecJson(CustomerEvent);

interface Customer {
	readonly id: string;
	readonly registered: boolean;
	readonly name: string;
	readonly email: string;
}

const CustomerSnapshot: Schema.Codec<Customer, Schema.Json> =
	Schema.toCodecJson(
		Schema.Struct({
			id: Schema.String,
			registered: Schema.Boolean,
			name: Schema.String,
			email: Schema.String,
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
				{ _tag: "EmailChanged", id: state.id, email: command.email },
			])
		: Result.fail({ _tag: "CustomerNotFound", id: state.id });
};

type CustomerRepository = PgRepository<string, Customer, CustomerEvent>;

const CustomerRepository = Context.Service<CustomerRepository>(
	"examples/CustomerRepository",
);

const CustomerPayload = Context.Service<PayloadTransform>(
	"examples/CustomerPayload",
);

const SUBJECT_KEYS_TABLE_SQL = `CREATE TABLE IF NOT EXISTS subject_keys (
  subject TEXT PRIMARY KEY,
  key_b64 TEXT NOT NULL
)`;

const DIRECTORY_TABLE_SQL = `CREATE TABLE IF NOT EXISTS customer_directory (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  email TEXT NOT NULL
)`;

const sqlClient = Effect.service(SqlClient);

const encoder = new TextEncoder();
const decoder = new TextDecoder();

const toBase64 = (bytes: Uint8Array): string =>
	Buffer.from(bytes).toString("base64");

const fromBase64 = (value: string): Uint8Array<ArrayBuffer> => {
	const raw = Buffer.from(value, "base64");
	const copy = new Uint8Array(new ArrayBuffer(raw.byteLength));

	copy.set(raw);

	return copy;
};

/** Bind ciphertext to its event or snapshot so it cannot be transplanted. */
const additionalDataOf = (context: PayloadContext): Uint8Array<ArrayBuffer> => {
	const text =
		context.kind === "event"
			? `${context.aggregateType}:${context.aggregateId}:${context.eventId}`
			: `${context.aggregateType}:${context.aggregateId}:snapshot:${context.version}`;

	const encoded = encoder.encode(text);
	const copy = new Uint8Array(new ArrayBuffer(encoded.byteLength));

	copy.set(encoded);

	return copy;
};

const generateKeyBase64 = async (): Promise<string> => {
	const key = await crypto.subtle.generateKey(
		{ name: "AES-GCM", length: 256 },
		true,
		["encrypt", "decrypt"],
	);

	const raw = await crypto.subtle.exportKey("raw", key);

	return toBase64(new Uint8Array(raw));
};

const importAesKey = (keyB64: string): Promise<CryptoKey> =>
	crypto.subtle.importKey(
		"raw",
		fromBase64(keyB64),
		{ name: "AES-GCM" },
		false,
		["encrypt", "decrypt"],
	);

const encryptJson = async (
	json: Schema.Json,
	keyB64: string,
	context: PayloadContext,
): Promise<Schema.Json> => {
	const key = await importAesKey(keyB64);
	const iv = crypto.getRandomValues(new Uint8Array(12));
	const plaintext = encoder.encode(JSON.stringify(json));
	const ciphertext = await crypto.subtle.encrypt(
		{ name: "AES-GCM", iv, additionalData: additionalDataOf(context) },
		key,
		plaintext,
	);

	return {
		alg: "AES-256-GCM",
		iv: toBase64(iv),
		ct: toBase64(new Uint8Array(ciphertext)),
	};
};

const decryptJson = async (
	payload: Schema.Json,
	keyB64: string,
	context: PayloadContext,
): Promise<Schema.Json> => {
	if (
		!Predicate.isObject(payload) ||
		!Predicate.isString(payload.iv) ||
		!Predicate.isString(payload.ct)
	) {
		throw new Error("Payload is not an AES-GCM envelope");
	}

	const key = await importAesKey(keyB64);
	const plaintext = await crypto.subtle.decrypt(
		{
			name: "AES-GCM",
			iv: fromBase64(payload.iv),
			additionalData: additionalDataOf(context),
		},
		key,
		fromBase64(payload.ct),
	);

	return JSON.parse(decoder.decode(plaintext)) as Schema.Json;
};

/**
 * WebCrypto AES-GCM transform with one key per customer in `subject_keys`.
 *
 * `encode` runs inside the append's transaction, so a new customer's key row
 * commits with its first event or rolls back with it. Snapshots never mint a
 * key: if the key is already gone, `encode` answers `forgotten` so a load that
 * races a forgetting cannot write a readable snapshot.
 */
const makeAesGcmTransform = Effect.fnUntraced(function* () {
	const sql = yield* SqlClient;

	const fault = (message: string) => (error: unknown) =>
		storageError(message, error);

	const readKey = (subject: string) =>
		sql<{ readonly key_b64: string }>`
			SELECT key_b64 FROM subject_keys WHERE subject = ${subject}
		`.pipe(
			Effect.map((rows) => rows[0]?.key_b64),
			Effect.mapError(fault(`Failed to read key for ${subject}`)),
		);

	const seal = (
		json: Schema.Json,
		keyB64: string,
		context: PayloadContext,
	): Effect.Effect<Schema.Json, DataError> =>
		Effect.tryPromise({
			try: () => encryptJson(json, keyB64, context),
			catch: (error) => serializationError("Failed to encrypt payload", error),
		});

	const open = (
		payload: Schema.Json,
		keyB64: string | undefined,
		context: PayloadContext,
	): Effect.Effect<Schema.Json | Forgotten, DataError> =>
		keyB64 === undefined
			? Effect.succeed(forgotten)
			: Effect.tryPromise({
					try: () => decryptJson(payload, keyB64, context),
					catch: (error) =>
						serializationError("Failed to decrypt payload", error),
				});

	const transform: PayloadTransform = {
		encode: (json, context) =>
			Effect.gen(function* () {
				if (context.kind === "snapshot") {
					const keyB64 = yield* readKey(context.aggregateId);

					if (keyB64 === undefined) return forgotten;

					return yield* seal(json, keyB64, context);
				}

				const freshKey = yield* Effect.tryPromise({
					try: generateKeyBase64,
					catch: (error) =>
						storageError("Failed to generate AES-GCM key", error),
				});

				yield* sql`
					INSERT INTO subject_keys (subject, key_b64)
					VALUES (${context.aggregateId}, ${freshKey})
					ON CONFLICT (subject) DO NOTHING
				`.pipe(Effect.mapError(fault("Failed to store customer key")));

				const keyB64 = yield* readKey(context.aggregateId);

				if (keyB64 === undefined) return forgotten;

				return yield* seal(json, keyB64, context);
			}),
		decode: (payload, context) =>
			Effect.flatMap(readKey(context.aggregateId), (keyB64) =>
				open(payload, keyB64, context),
			),
		decodeMany: (entries) =>
			Effect.gen(function* () {
				const subjects = [
					...new Set(entries.map((entry) => entry.context.aggregateId)),
				];

				const rows = yield* sql<{
					readonly subject: string;
					readonly key_b64: string;
				}>`
					SELECT subject, key_b64 FROM subject_keys
					WHERE subject IN (SELECT jsonb_array_elements_text(${JSON.stringify(subjects)}::text::jsonb))
				`.pipe(Effect.mapError(fault("Failed to read customer keys")));

				const keys = new Map(rows.map((row) => [row.subject, row.key_b64]));

				return yield* Effect.forEach(entries, (entry) =>
					open(
						entry.payload,
						keys.get(entry.context.aggregateId),
						entry.context,
					),
				);
			}),
	};

	return transform;
});

const customerSource = (payload: PayloadTransform) =>
	({
		aggregateType: "Customer",
		events: CustomerEventCodec,
		schemaVersion: 1,
		subject: "id",
		payload,
	}) as const;

const makeDirectoryProjection = (payload: PayloadTransform) =>
	defineProjection({
		name: "customer_directory",
		on: [
			on(customerSource(payload), {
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
	events: CustomerEventCodec,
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

const PayloadLive = Layer.effect(CustomerPayload, makeAesGcmTransform());

const CustomerRepositoryLive = Layer.effect(
	CustomerRepository,
	Effect.flatMap(Effect.service(CustomerPayload), (payload) =>
		makePgRepository<string, Customer, CustomerEvent>({
			...customerSource(payload),
			evolve: evolveCustomer,
			initial: initialCustomer,
			snapshots: { codec: CustomerSnapshot, schemaVersion: 1, every: 2 },
		}),
	),
);

const App = makePgCommandBusLayer<
	CustomerCommand,
	CustomerError,
	CustomerRepository
>({
	workflows,
	projections: [],
}).pipe(
	Layer.provideMerge(CustomerRepositoryLive),
	Layer.provideMerge(PayloadLive),
	Layer.provideMerge(layerExampleDatabase("example_pg_forget")),
);

const program = Effect.gen(function* () {
	yield* installPgEventStore();
	yield* installPgCommandBus();
	yield* installPgSubscriptions();
	yield* installSchema([SUBJECT_KEYS_TABLE_SQL, DIRECTORY_TABLE_SQL]);

	const sql = yield* SqlClient;
	const bus = yield* Effect.service(Bus);
	const customers = yield* Effect.service(CustomerRepository);
	const payload = yield* Effect.service(CustomerPayload);
	const directory = makeDirectoryProjection(payload);
	const projector = yield* makePgProjector(directory);

	// A second view of the same table without snapshots, so we can check that
	// the forgotten customer's events themselves are unreadable too.
	const customersEventsOnly = yield* makePgRepository<
		string,
		Customer,
		CustomerEvent
	>({
		...customerSource(payload),
		evolve: evolveCustomer,
		initial: initialCustomer,
	});

	yield* say(
		"1. Two customers, encrypted with AES-GCM, snapshotted and projected",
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

	// Loading after 2 events writes an encrypted snapshot for each customer.
	const aliceBefore = yield* customers.load("cust-1");
	const bobBefore = yield* customers.load("cust-2");

	yield* projector.catchUp;

	const directoryBefore = yield* readDirectory;

	yield* say(`    directory: ${formatDirectory(directoryBefore)}`);

	const rawEventsBefore = yield* sql<{ readonly payload: string }>`
		SELECT payload::text AS payload FROM events ORDER BY global_seq
	`;

	const rawSnapshotsBefore = yield* sql<{ readonly payload: string }>`
		SELECT payload::text AS payload FROM snapshots ORDER BY aggregate_id
	`;

	const plaintextInStore =
		rawEventsBefore.some(
			(row) =>
				row.payload.includes("Alice") ||
				row.payload.includes("Bob") ||
				row.payload.includes("example.com"),
		) ||
		rawSnapshotsBefore.some(
			(row) =>
				row.payload.includes("Alice") ||
				row.payload.includes("Bob") ||
				row.payload.includes("example.com"),
		);

	yield* say(
		`    ${rawEventsBefore.length} events, ${rawSnapshotsBefore.length} snapshots, plaintext in store: ${plaintextInStore}`,
	);

	yield* say("2. Forget cust-1 by deleting its key (no event is rewritten)");
	yield* sql`DELETE FROM subject_keys WHERE subject = ${"cust-1"}`;

	const directoryStillHasCopy = yield* readDirectory;

	yield* say(
		`    existing read model still holds its copy: ${formatDirectory(directoryStillHasCopy)}`,
	);

	yield* say(
		"3. cust-1's snapshot and events are unreadable; cust-2 is intact",
	);

	const snapshotLoad = yield* Effect.result(customers.load("cust-1"));
	const eventsLoad = yield* Effect.result(customersEventsOnly.load("cust-1"));
	const bobAfterForget = yield* customers.load("cust-2");

	const snapshotError = Result.isFailure(snapshotLoad)
		? snapshotLoad.failure
		: undefined;

	const eventsError = Result.isFailure(eventsLoad)
		? eventsLoad.failure
		: undefined;

	yield* say(
		`    cust-1 unreadable: snapshot ${snapshotError?._tag}, events ${eventsError?._tag}`,
	);
	yield* say(
		`    cust-2 intact: ${bobAfterForget.state.name} (${bobAfterForget.state.email}) at v${bobAfterForget.version}`,
	);

	yield* say("4. Rebuild omits cust-1 and keeps cust-2");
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

	const snapshotCountAfter = yield* sql<{ readonly count: string }>`
		SELECT count(*)::text AS count FROM snapshots
	`;

	yield* say(`    rebuilt directory: ${formatDirectory(directoryAfter)}`);

	return {
		aliceBefore: `${aliceBefore.state.name}:${aliceBefore.state.email}`,
		bobBefore: `${bobBefore.state.name}:${bobBefore.state.email}`,
		plaintextInStore,
		eventCountBefore: rawEventsBefore.length,
		snapshotCountBefore: rawSnapshotsBefore.length,
		eventCountAfter: Number(eventCountAfter[0]?.count ?? 0),
		snapshotCountAfter: Number(snapshotCountAfter[0]?.count ?? 0),
		directoryBeforeCount: directoryBefore.length,
		directoryStillHasAlice: directoryStillHasCopy.some(
			(row) => row.id === "cust-1",
		),
		snapshotForgotten:
			isSubjectForgotten(snapshotError) && snapshotError.eventId === undefined,
		eventsForgotten:
			isSubjectForgotten(eventsError) && eventsError.eventId !== undefined,
		bobIntact:
			bobAfterForget.state.name === "Bob" &&
			bobAfterForget.state.email === "bob+2@example.com" &&
			bobAfterForget.version === 2,
		directoryAfter: formatDirectory(directoryAfter),
	};
});

const result = await Effect.runPromise(
	Effect.scoped(program).pipe(Effect.provide(App)),
);

if (
	result.aliceBefore !== "Alice:alice+2@example.com" ||
	result.bobBefore !== "Bob:bob+2@example.com" ||
	result.plaintextInStore ||
	result.eventCountBefore !== 4 ||
	result.snapshotCountBefore !== 2 ||
	result.eventCountAfter !== 5 ||
	result.snapshotCountAfter !== 2 ||
	result.directoryBeforeCount !== 2 ||
	!result.directoryStillHasAlice ||
	!result.snapshotForgotten ||
	!result.eventsForgotten ||
	!result.bobIntact ||
	result.directoryAfter !== "cust-2 (Bob, bob+new@example.com)"
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}
