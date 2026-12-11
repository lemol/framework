/**
 * What a page would run: a store on sql.js, a repository whose personal
 * fields are sealed under `gdpr()`, a pseudonym, and a seal signed and
 * checked. `test/crypto/browser.test.ts` bundles this for a browser and runs
 * the bundle where there is no `Buffer`, no `process` and no `node:crypto`.
 * The WebAssembly is handed in as `globalThis.__sqlWasm`.
 */
import {
	SqliteDatabase,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { layerSqlite } from "@lemol/framework/eventstore-sqlite/sql-js";
import {
	GENESIS_SEAL_HASH,
	ed25519Seal,
	ed25519SealVerifier,
	generateEd25519SealKeyPair,
	hmacSeal,
	sha256Hex,
} from "@lemol/framework/integrity";
import {
	defaultFieldCipher,
	gdpr,
	layerLocalKeyWrap,
	layerPrivacy,
	makePseudonyms,
} from "@lemol/framework/privacy";
import {
	installSqliteSubjectKeys,
	layerSqliteSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import { makeSqliteEventStoreSchemaSql } from "@lemol/framework/utils-sqlite";
import { Config, Effect, Layer, Redacted, Result } from "effect";
import {
	CustomerState,
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "./customer";

const masterKey = btoa("0123456789abcdef0123456789abcdef");

const customers = {
	...customerSource,
	tableName: "events",
	evolve: evolveCustomer,
	initial: initialCustomer,
	snapshots: {
		tableName: "customer_snapshots",
		codec: CustomerState,
		schemaVersion: 1,
		every: 1,
	},
};

const db = layerSqlite({
	dbPath: ":memory:",
	schemaStatements: makeSqliteEventStoreSchemaSql({
		snapshotTables: ["customer_snapshots"],
	}),
	sqlJs: {
		wasmBinary: (globalThis as { readonly __sqlWasm?: ArrayBuffer }).__sqlWasm!,
	},
});

const wrap = layerLocalKeyWrap(
	Config.succeed(Redacted.make(masterKey)),
	"master-1",
).pipe(Layer.orDie);

const keys = layerSqliteSubjectKeys().pipe(Layer.provideMerge(wrap));

const installed = Layer.effectDiscard(
	installSqliteSubjectKeys().pipe(Effect.orDie),
);

const sealed = (value: unknown) =>
	typeof value === "string" && value.startsWith("pd1.A256GCM.");

const stored = Effect.gen(function* () {
	const repository = yield* makeSQLiteRepository(customers);
	const sqlite = yield* SqliteDatabase;

	Result.getOrThrow(
		repository.save(
			"cus-1",
			0,
			[registered("cus-1", "Secret Name", "secret@example.com")],
			metadata,
		),
	);

	const loaded = Result.getOrThrow(repository.load("cus-1")).state as {
		readonly name: string;
		readonly email: string;
	};

	const payloads = (
		sqlite.all("SELECT payload FROM events") as ReadonlyArray<{
			readonly payload: string;
		}>
	).map((row) => JSON.parse(row.payload) as Record<string, unknown>);

	return {
		name: loaded.name,
		email: loaded.email,
		events: payloads.length,
		everySealed:
			payloads.length > 0 &&
			payloads.every(
				(payload) => sealed(payload.name) && sealed(payload.email),
			),
	};
}).pipe(
	Effect.provide(
		layerPrivacy(gdpr()).pipe(
			Layer.provide(keys),
			Layer.provideMerge(keys),
			Layer.provideMerge(installed),
			Layer.provideMerge(db),
		),
	),
);

const seal = {
	sealSeq: 1,
	previousHash: GENESIS_SEAL_HASH,
	sealHash: sha256Hex("the first seal"),
	eventCount: 1,
	position: { globalSeq: 1 },
	sealedAt: "2026-01-01T00:00:00.000Z",
};

const signed = Effect.gen(function* () {
	const pair = generateEd25519SealKeyPair();
	const other = generateEd25519SealKeyPair();
	const signer = ed25519Seal(pair.privateKey);
	const signature = yield* signer.sign(seal);
	const hmac = hmacSeal(Redacted.make("a shared secret"));
	const mac = yield* hmac.sign(seal);

	return {
		algorithm: signature.algorithm,
		bySigner: yield* signer.verify(seal, signature),
		byPublicKey: yield* ed25519SealVerifier(pair.publicKey).verify(
			seal,
			signature,
		),
		byAnotherKey: yield* ed25519SealVerifier(other.publicKey).verify(
			seal,
			signature,
		),
		ofAnotherSeal: yield* signer.verify({ ...seal, sealSeq: 2 }, signature),
		hmac: yield* hmac.verify(seal, mac),
		hmacOfAnotherSeal: yield* hmac.verify({ ...seal, sealSeq: 2 }, mac),
	};
});

const pseudonyms = makePseudonyms({
	email: {
		keys: [{ version: 1, key: new Uint8Array(32).fill(7) }],
	},
});

const globals = globalThis as {
	readonly Buffer?: unknown;
	readonly process?: unknown;
};

/** What the test reads, and the page that tries it in a real browser. */
export const outcome = Effect.runPromise(
	Effect.gen(function* () {
		return {
			buffer: typeof globals.Buffer,
			process: typeof globals.process,
			cipher: defaultFieldCipher().name,
			digest: sha256Hex("abc"),
			pseudonym: pseudonyms.pseudonym("email", "ada@example.org"),
			stored: yield* stored,
			signed: yield* signed,
		};
	}),
);
