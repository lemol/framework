/**
 * Forgetting a customer on Postgres by destroying one wrapped encryption key,
 * with no event rewritten, and rotating the master key halfway through.
 *
 *   bun examples/pg-forget/main.ts
 *   PG_DRIVER=bun bun examples/pg-forget/main.ts
 *
 * Shows: a WebCrypto AES-GCM payload transform backed by `SubjectKeys` and
 * `layerPgSubjectKeys`. Two customers register and update their emails, each
 * getting an encrypted snapshot and a row in a read model. Halfway through,
 * `rewrapSubjectKeys` rotates the master key from `master-1` to `master-2`
 * without touching any event, and a fresh runtime holding only `master-2`
 * continues reading both customers. Destroying one customer's key makes both
 * its events and its snapshot unreadable (`SubjectForgotten`) and refuses new
 * mints via the erasure fence, while the other customer is untouched.
 * Rebuilding the read model skips the forgotten customer's events and leaves
 * only the remaining customer behind.
 */
import { randomBytes } from "node:crypto";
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
	KeyWrap,
	type SubjectKey,
	SubjectKeys,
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
				{ _tag: "EmailChanged", id: command.id, email: command.email },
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

const DIRECTORY_TABLE_SQL = `CREATE TABLE IF NOT EXISTS customer_directory (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  email TEXT NOT NULL
)`;

const EncryptedPayload = Schema.Struct({
	alg: Schema.Literal("AES-256-GCM"),
	keyId: Schema.String,
	version: Schema.Number,
	iv: Schema.String,
	ct: Schema.String,
});

type EncryptedPayload = Schema.Schema.Type<typeof EncryptedPayload>;

const sqlClient = Effect.service(SqlClient);

const encoder = new TextEncoder();
const decoder = new TextDecoder();

const toBase64 = (bytes: Uint8Array): string =>
	Buffer.from(bytes).toString("base64");

const toArrayBufferView = (bytes: Uint8Array): Uint8Array<ArrayBuffer> => {
	const copy = new Uint8Array(new ArrayBuffer(bytes.byteLength));

	copy.set(bytes);

	return copy;
};

const fromBase64 = (value: string): Uint8Array<ArrayBuffer> =>
	toArrayBufferView(Buffer.from(value, "base64"));

/** Bind ciphertext to its event or snapshot so it cannot be transplanted. */
const additionalDataOf = (context: PayloadContext): Uint8Array<ArrayBuffer> => {
	const text =
		context.kind === "event"
			? `${context.aggregateType}:${context.aggregateId}:${context.eventId}`
			: `${context.aggregateType}:${context.aggregateId}:snapshot:${context.version}`;

	return toArrayBufferView(encoder.encode(text));
};

const importAesKey = (rawKey: Uint8Array): Promise<CryptoKey> =>
	crypto.subtle.importKey(
		"raw",
		toArrayBufferView(rawKey),
		{ name: "AES-GCM" },
		false,
		["encrypt", "decrypt"],
	);

const encryptJson = async (
	json: Schema.Json,
	subjectKey: SubjectKey,
	context: PayloadContext,
): Promise<Schema.Json> => {
	const key = await importAesKey(subjectKey.key);
	const iv = crypto.getRandomValues(new Uint8Array(12));
	const plaintext = encoder.encode(JSON.stringify(json));
	const ciphertext = await crypto.subtle.encrypt(
		{ name: "AES-GCM", iv, additionalData: additionalDataOf(context) },
		key,
		plaintext,
	);

	return {
		alg: "AES-256-GCM",
		keyId: subjectKey.keyId,
		version: subjectKey.version,
		iv: toBase64(iv),
		ct: toBase64(new Uint8Array(ciphertext)),
	};
};

const decryptJson = async (
	envelope: EncryptedPayload,
	rawKey: Uint8Array,
	context: PayloadContext,
): Promise<Schema.Json> => {
	const key = await importAesKey(rawKey);
	const plaintext = await crypto.subtle.decrypt(
		{
			name: "AES-GCM",
			iv: fromBase64(envelope.iv),
			additionalData: additionalDataOf(context),
		},
		key,
		fromBase64(envelope.ct),
	);

	return JSON.parse(decoder.decode(plaintext)) as Schema.Json;
};

/**
 * WebCrypto AES-GCM transform backed by `SubjectKeys`.
 *
 * `encode` runs inside the append's transaction, so a new customer's wrapped
 * key commits with its first event or rolls back with it. Snapshots never mint
 * a key: if the subject is not active, `encode` answers `forgotten` so a load
 * that races a forgetting cannot write a readable snapshot.
 */
const makeAesGcmTransform = Effect.fnUntraced(function* () {
	const keys = yield* SubjectKeys;

	const seal = (
		json: Schema.Json,
		subjectKey: SubjectKey,
		context: PayloadContext,
	): Effect.Effect<Schema.Json, DataError> =>
		Effect.tryPromise({
			try: () => encryptJson(json, subjectKey, context),
			catch: (error) => serializationError("Failed to encrypt payload", error),
		});

	const open = (
		payload: Schema.Json,
		context: PayloadContext,
	): Effect.Effect<Schema.Json | Forgotten, DataError> =>
		Effect.gen(function* () {
			const envelope = yield* Schema.decodeUnknownEffect(EncryptedPayload)(
				payload,
			).pipe(
				Effect.mapError((error) =>
					serializationError("Payload is not an AES-GCM envelope", error),
				),
			);

			const rawKey = yield* keys.open(envelope.keyId, envelope.version);

			return yield* Effect.tryPromise({
				try: () => decryptJson(envelope, rawKey, context),
				catch: (error) =>
					serializationError("Failed to decrypt payload", error),
			});
		}).pipe(
			Effect.catchTag("SubjectForgotten", () => Effect.succeed(forgotten)),
			Effect.catchTag("KeyWrapError", (error) =>
				Effect.fail(storageError("Failed to unwrap subject key", error)),
			),
		);

	const transform: PayloadTransform = {
		encode: (json, context) =>
			Effect.gen(function* () {
				if (context.kind === "snapshot") {
					const status = yield* keys.status(context.aggregateId);

					if (status.state !== "active") return forgotten;

					const rawKey = yield* keys.open(status.keyId, status.version);

					return yield* seal(
						json,
						{ keyId: status.keyId, version: status.version, key: rawKey },
						context,
					);
				}

				const subjectKey = yield* keys.keyFor(context.aggregateId);

				return yield* seal(json, subjectKey, context);
			}).pipe(
				Effect.catchTag("SubjectForgotten", () => Effect.succeed(forgotten)),
				Effect.catchTag("KeyWrapError", (error) =>
					Effect.fail(storageError("Failed to unwrap subject key", error)),
				),
			),
		decode: open,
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
		Layer.provideMerge(PayloadLive),
		Layer.provideMerge(
			layerPgSubjectKeys({ cacheFor: "30 seconds" }).pipe(
				Layer.provideMerge(wrap),
			),
		),
	);

const phaseBeforeRotation = Effect.gen(function* () {
	const sql = yield* SqlClient;
	const bus = yield* Effect.service(Bus);
	const customers = yield* Effect.service(CustomerRepository);
	const payload = yield* Effect.service(CustomerPayload);
	const directory = makeDirectoryProjection(payload);
	const projector = yield* makePgProjector(directory);

	yield* say(
		"1. Two customers, encrypted with AES-GCM under SubjectKeys (master-1)",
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
		eventCountBefore: rawEventsBefore.length,
		snapshotCountBefore: rawSnapshotsBefore.length,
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
	const payload = yield* Effect.service(CustomerPayload);
	const keys = yield* SubjectKeys;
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
		"4. cust-1's snapshot, events and new mints fail with SubjectForgotten; cust-2 is intact",
	);

	const snapshotLoad = yield* Effect.result(customers.load("cust-1"));
	const eventsLoad = yield* Effect.result(customersEventsOnly.load("cust-1"));
	const remintAttempt = yield* Effect.result(keys.keyFor("cust-1"));
	const bobAfterForget = yield* customers.load("cust-2");

	const snapshotError = Result.isFailure(snapshotLoad)
		? snapshotLoad.failure
		: undefined;

	const eventsError = Result.isFailure(eventsLoad)
		? eventsLoad.failure
		: undefined;

	const remintError = Result.isFailure(remintAttempt)
		? remintAttempt.failure
		: undefined;

	yield* say(
		`    cust-1 unreadable: snapshot ${snapshotError?._tag}, events ${eventsError?._tag}, remint ${remintError?._tag}`,
	);
	yield* say(
		`    cust-2 intact: ${bobAfterForget.state.name} (${bobAfterForget.state.email}) at v${bobAfterForget.version}`,
	);

	yield* say("5. Rebuild omits cust-1 and keeps cust-2");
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
		openedUnderMaster2:
			aliceAfterRotate.state.email === "alice+2@example.com" &&
			bobAfterRotate.state.email === "bob+2@example.com",
		cust1Destroyed: cust1Status.state === "destroyed",
		directoryStillHasAlice: directoryStillHasCopy.some(
			(row) => row.id === "cust-1",
		),
		snapshotForgotten:
			isSubjectForgotten(snapshotError) && snapshotError.eventId === undefined,
		eventsForgotten:
			isSubjectForgotten(eventsError) && eventsError.eventId !== undefined,
		remintForgotten: remintError?._tag === "SubjectForgotten",
		bobIntact:
			bobAfterForget.state.name === "Bob" &&
			bobAfterForget.state.email === "bob+2@example.com" &&
			bobAfterForget.version === 2,
		eventCountAfter: Number(eventCountAfter[0]?.count ?? 0),
		snapshotCountAfter: Number(snapshotCountAfter[0]?.count ?? 0),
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
	!result.snapshotForgotten ||
	!result.eventsForgotten ||
	!result.remintForgotten ||
	!result.bobIntact ||
	result.eventCountAfter !== 5 ||
	result.snapshotCountAfter !== 2 ||
	result.directoryAfter !== "cust-2 (Bob, bob+new@example.com)"
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}
