/**
 * A tamper-evident log on Postgres: a change to history made behind the
 * application's back is found, and the event it touched is named.
 *
 *   bun examples/pg-tamper/main.ts
 *   PG_DRIVER=bun bun examples/pg-tamper/main.ts
 *
 * Shows: a log sealer that hashes each event as it reads it and seals the log
 * every four events, each seal signed and handed to `onSeal` to be kept
 * outside the database. Then two runs, each on a log of its own:
 *
 * - A deposit's amount is changed by SQL. The account loads with the new
 *   balance and nothing in the application notices, but `verifyLog` reports
 *   the log broken, `altered`, at that deposit. An event past the last seal,
 *   changed the same way, goes unseen: no seal covers it yet.
 * - A deposit is deleted by SQL, and `verifyLog` reports it `missing`.
 *
 * The first run signs with Ed25519 and verifies with the public key alone; the
 * second signs and verifies with one HMAC secret.
 */
import {
	type PgRepository,
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { type Recording, recordVerification } from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-pg";
import {
	type SealSigner,
	type SealVerifier,
	type SerializedSeal,
	type VerifyLogReport,
	deserializeSeal,
	ed25519Seal,
	ed25519SealVerifier,
	generateEd25519SealKeyPair,
	hmacSeal,
	serializeSeal,
} from "@lemol/framework/integrity";
import {
	installPgLogSealer,
	makePgLogSealer,
	verifyPgLog,
} from "@lemol/framework/integrity-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import { Config, Context, Effect, Layer, Redacted } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Account,
	type AccountCommand,
	type AccountError,
	type AccountEvent,
	accountRepositoryConfig,
	accountSource,
	accountWorkflows,
	say,
} from "../bank/domain";
import { accountModel, describeBank } from "../bank/inspect";
import { layerExampleDatabase } from "../bank/pg";
import { expectMasked, publishBundle } from "../inspect";

type AccountRepository = PgRepository<string, Account, AccountEvent>;

const AccountRepository = Context.Service<AccountRepository>(
	"examples/AccountRepository",
);

const Bus = PgCommandBus<AccountCommand, AccountError>();

const App = makePgCommandBusLayer<
	AccountCommand,
	AccountError,
	AccountRepository
>({
	workflows: accountWorkflows(AccountRepository),
	projections: [],
}).pipe(
	Layer.provideMerge(
		Layer.effect(
			AccountRepository,
			makePgRepository<string, Account, AccountEvent>(accountRepositoryConfig),
		),
	),
);

// Where seals are kept outside the database: in production, object storage
// with a retention lock, a timestamping service, or another account. Here, a
// map the database cannot reach.
const lockedBucket = new Map<string, string>();

const exec = (statement: string) =>
	Effect.flatMap(Effect.service(SqlClient), (sql) =>
		Effect.asVoid(sql.unsafe(statement)),
	);

// The id of an account's first deposit of an amount, found as a tamperer
// would find it.
const depositOf = (id: string, amount: number) =>
	Effect.flatMap(Effect.service(SqlClient), (sql) =>
		Effect.map(
			sql<{ readonly event_id: string }>`
				SELECT event_id::text AS event_id FROM events
				WHERE aggregate_id = ${id} AND event_type = 'Deposited'
					AND payload->>'amount' = ${String(amount)}
				ORDER BY global_seq LIMIT 1
			`,
			(rows) => rows[0]!.event_id,
		),
	);

const describeReport = (
	report: VerifyLogReport,
	names: ReadonlyMap<string, string>,
) =>
	report.status === "sound"
		? `sound: ${report.verifiedEvents} events in ${report.sealCount} seals, ${report.unsealed} not yet sealed`
		: `broken: ${report.kind}, at ${names.get(report.eventId ?? "") ?? report.eventId}`;

interface Scenario {
	readonly name: string;
	readonly sign: SealSigner;
	readonly verifier: SealVerifier;
	readonly tamper: Effect.Effect<
		{
			readonly eventId: string;
			readonly label: string;
			readonly balance?: bigint;
		},
		unknown,
		SqlClient | AccountRepository
	>;
}

const scenario = ({ name, sign, verifier, tamper }: Scenario) =>
	Effect.gen(function* () {
		yield* installPgEventStore();
		yield* installPgCommandBus();
		yield* installPgLogSealer();

		const bus = yield* Effect.service(Bus);

		// In a server, `layerPgLogSealer(options)` runs it in the background,
		// the way a projector is added.
		const sealer = yield* makePgLogSealer({
			every: 4,
			sign,
			onSeal: (seal) =>
				Effect.sync(() => {
					lockedBucket.set(
						`${name}/seals/${seal.sealSeq}.json`,
						JSON.stringify(serializeSeal(seal)),
					);
				}),
		});

		yield* say(`${name}: three accounts, eight events, sealed every four`);

		for (const [id, owner] of [
			["alice", "Alice"],
			["bob", "Bob"],
			["carol", "Carol"],
		] as const) {
			yield* bus.dispatch({ _tag: "OpenAccount", id, owner });
		}

		yield* bus.dispatch({ _tag: "Deposit", id: "alice", amount: 100n });
		yield* bus.dispatch({ _tag: "Deposit", id: "bob", amount: 50n });
		yield* bus.dispatch({ _tag: "Deposit", id: "carol", amount: 70n });
		yield* bus.dispatch({
			_tag: "Transfer",
			from: "alice",
			to: "bob",
			amount: 30n,
		});

		const seals = yield* sealer.catchUp;

		// One more, past the last seal: no seal covers it yet.
		yield* bus.dispatch({ _tag: "Deposit", id: "carol", amount: 5n });

		const kept = [...lockedBucket.entries()]
			.filter(([key]) => key.startsWith(`${name}/`))
			.map(([, json]) => deserializeSeal(JSON.parse(json) as SerializedSeal));

		const verify = verifyPgLog({ verifier, externalSeals: kept });
		const names = new Map<string, string>();
		const before = yield* verify;

		yield* say(`    ${seals.length} seals kept outside the database`);
		yield* say(`    ${describeReport(before, names)}`);

		const tampered = yield* tamper;

		names.set(tampered.eventId, tampered.label);

		const after = yield* verify;
		const detail = after.status === "broken" ? after.detail : "";

		yield* say(`    ${describeReport(after, names)}`);
		yield* say(`    ${detail}`);

		// The run as a recording: the log as it now stands, its seals, and what
		// each verification found — the second one names where it broke.
		const recording = yield* exportRecording({
			system: "sealed-bank",
			title:
				name === "altered"
					? "A balance changed behind the log"
					: "An event deleted",
			sources: [accountSource],
			models: { Account: accountModel },
			integrity: [recordVerification(before), recordVerification(after)],
		});

		expectMasked(recording, ['"Alice"', '"Bob"', '"Carol"']);

		return {
			seals: seals.length,
			kept: kept.length,
			before,
			after,
			tampered,
			recording,
		};
	}).pipe(
		Effect.provide(
			App.pipe(Layer.provideMerge(layerExampleDatabase("example_pg_tamper"))),
		),
	);

// Run 1: a balance changed behind the application's back.
const ed25519 = generateEd25519SealKeyPair();

// The sealer holds the private key; whoever verifies needs only the public.
const auditor = ed25519SealVerifier(ed25519.publicKey, { keyId: "seal-2026" });

const altered = scenario({
	name: "altered",
	sign: ed25519Seal(ed25519.privateKey, { keyId: "seal-2026" }),
	verifier: auditor,
	tamper: Effect.gen(function* () {
		const accounts = yield* Effect.service(AccountRepository);

		// First, the event past the last seal: the seals cannot see it.
		const late = yield* depositOf("carol", 5);

		yield* exec(
			`UPDATE events SET payload = jsonb_set(payload, '{amount}', '"500"') WHERE event_id = '${late}'`,
		);

		const unseen = yield* verifyPgLog({ verifier: auditor });

		yield* say(
			`    a change past the last seal goes unseen: ${unseen.status}, ${unseen.status === "sound" ? unseen.unsealed : "?"} not yet sealed`,
		);

		if (unseen.status !== "sound" || unseen.unsealed !== 1) {
			return yield* Effect.fail(`unexpected: ${JSON.stringify(unseen)}`);
		}

		// Then a sealed one: bob's deposit of 50 becomes 50000.
		const eventId = yield* depositOf("bob", 50);

		yield* say("    UPDATE events: bob's deposit of 50 becomes 50000");
		yield* exec(
			`UPDATE events SET payload = jsonb_set(payload, '{amount}', '"50000"') WHERE event_id = '${eventId}'`,
		);

		const bob = yield* accounts.load("bob");

		yield* say(`    the application loads bob with ${bob.state.balance}`);

		return {
			eventId,
			label: "bob's deposit of 50",
			balance: bob.state.balance,
		};
	}),
});

// Run 2: an event deleted. The HMAC key comes from `Config.redacted`, as
// `Config.redacted("LOG_SEAL_KEY")` would read it from the environment.
const hmac = hmacSeal(Config.succeed(Redacted.make("not-a-real-secret")));

const missing = scenario({
	name: "missing",
	sign: hmac,
	verifier: hmac,
	tamper: Effect.gen(function* () {
		const eventId = yield* depositOf("carol", 70);

		yield* say("    DELETE FROM events: carol's deposit of 70");
		yield* exec(`DELETE FROM events WHERE event_id = '${eventId}'`);

		return { eventId, label: "carol's deposit of 70" };
	}),
});

const first = await Effect.runPromise(Effect.scoped(altered));
const second = await Effect.runPromise(Effect.scoped(missing));

const description = describeBank({ name: "sealed-bank" });

publishBundle("sealed-bank", description, [first.recording, second.recording]);

const recorded = (recording: Recording) =>
	recording.entries
		.flatMap((entry) =>
			entry.kind === "integrity"
				? [entry.op === "seal" ? "seal" : (entry.result ?? "")]
				: [],
		)
		.join();

const soundBefore = (report: VerifyLogReport) =>
	report.status === "sound" &&
	report.sealCount === 2 &&
	report.verifiedEvents === 8 &&
	report.unsealed === 1;

const brokenAt = (report: VerifyLogReport, kind: string, eventId: string) =>
	report.status === "broken" &&
	report.kind === kind &&
	report.eventId === eventId;

if (
	first.seals !== 2 ||
	first.kept !== 2 ||
	!soundBefore(first.before) ||
	!brokenAt(first.after, "altered", first.tampered.eventId) ||
	first.tampered.balance !== 50_030n ||
	recorded(first.recording) !== "seal,seal,sound,altered" ||
	recorded(second.recording) !== "seal,seal,sound,missing" ||
	second.seals !== 2 ||
	second.kept !== 2 ||
	!soundBefore(second.before) ||
	!brokenAt(second.after, "missing", second.tampered.eventId)
) {
	throw new Error(
		`Unexpected outcome: ${JSON.stringify({ first, second }, (_, value) =>
			typeof value === "bigint" ? value.toString() : value,
		)}`,
	);
}
