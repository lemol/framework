/**
 * What `pciDss()` turns on, in one line of wiring, on Postgres.
 *
 *   bun examples/pg-pci/main.ts
 *   PG_DRIVER=bun bun examples/pg-pci/main.ts
 *
 * Shows: a shop's payments, each holding the card number it was paid with.
 * The only privacy wiring is `layerPrivacy(pciDss())`, given the subject
 * keys; beside it the application provides an access log and a sealer. A
 * payment schema that also holds the card's security code is refused at
 * start, naming requirement 3.3.1.2. The card number is readable in no row
 * of the events table; a read of it inside `withAccess` is recorded; and
 * `describePrivacy` lists what is in force, among it the twelve-month
 * minimum the preset declares for recorded reads (no part deletes an access
 * record, and none reads that period).
 *
 * Encryption, keeping apart and a keyed hash are the forms the preset
 * accepts for a card number, the first being the one it applies. It serves
 * the requirements it names and certifies nothing: the guide's page for
 * `pciDss()` lists what the standard asks that no setting can provide.
 */
import { randomBytes } from "node:crypto";
import { type PolicyViolation, personal } from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	installPgLogSealer,
	makePgLogSealer,
} from "@lemol/framework/integrity-pg";
import {
	accesses,
	describePrivacy,
	layerLocalKeyWrap,
	layerPrivacy,
	pciDss,
	withAccess,
} from "@lemol/framework/privacy";
import {
	installPgSubjectAccess,
	installPgSubjectKeys,
	layerPgAccessLog,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { Cause, Config, Effect, Exit, Layer, Redacted, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { say } from "../bank/domain";
import { layerExampleDatabase } from "../bank/pg";

const cardNumber = personal(Schema.String, {
	category: "card-number",
	erased: "",
});

const PaymentTaken = Schema.TaggedStruct("PaymentTaken", {
	id: Schema.String,
	pan: cardNumber,
	amount: Schema.Number,
});

// What a careless checkout would keep: the security code beside the number.
const PaymentTakenWithCode = Schema.TaggedStruct("PaymentTaken", {
	id: Schema.String,
	pan: cardNumber,
	cvv: personal(Schema.String, {
		category: { name: "card-verification", special: false },
		erased: "",
	}),
	amount: Schema.Number,
});

type PaymentTaken = Schema.Schema.Type<typeof PaymentTaken>;

// No `protect`: the card number is encrypted because the preset says so.
const paymentSource = {
	aggregateType: "Payment",
	events: Schema.toCodecJson(PaymentTaken),
	schemaVersion: 1,
	subject: "id",
} as const;

const repository = <Event>(source: {
	readonly aggregateType: string;
	readonly events: Schema.Codec<Event, Schema.Json>;
	readonly schemaVersion: number;
	readonly subject: string;
}) =>
	makePgRepository({
		...source,
		initial: () => 0,
		evolve: (total: number, event: Event) =>
			total + (event as { readonly amount: number }).amount,
	});

const Keys = layerPgSubjectKeys().pipe(
	Layer.provideMerge(
		layerLocalKeyWrap(
			Config.succeed(Redacted.make(randomBytes(32).toString("base64"))),
			"master-1",
		).pipe(Layer.orDie),
	),
);

// The one line: everything built under it takes its settings from pciDss().
const Privacy = layerPrivacy(pciDss()).pipe(Layer.provideMerge(Keys));

const App = layerPgAccessLog({ instance: "till-2" }).pipe(
	Layer.provideMerge(Privacy),
	Layer.provideMerge(layerExampleDatabase("example_pg_pci")),
);

const metadata = { correlationId: "checkout", causationId: "", actor: null };

const card = "4111111111111111";

const program = Effect.gen(function* () {
	yield* installPgEventStore();
	yield* installPgSubjectKeys();
	yield* installPgSubjectAccess();
	yield* installPgLogSealer();

	const sql = yield* SqlClient;

	yield* say("1. A schema that keeps the security code is refused at start");

	const refused = yield* Effect.exit(
		repository({
			...paymentSource,
			aggregateType: "Checkout",
			events: Schema.toCodecJson(PaymentTakenWithCode),
		}),
	);

	const finding = Exit.isFailure(refused)
		? (Cause.squash(refused.cause) as PolicyViolation).findings?.[0]
		: undefined;

	yield* say(
		`    refused: ${finding?.rule} at ${finding?.source}.${finding?.path} (${finding?.clause})`,
	);

	yield* say("2. A payment is taken; its card number is stored unreadable");

	// In a server, `layerPgLogSealer()` runs it in the background.
	const sealer = yield* makePgLogSealer();
	const payments = yield* repository(paymentSource);

	const taken: PaymentTaken = {
		_tag: "PaymentTaken",
		id: "pay-1",
		pan: card,
		amount: 42,
	};

	yield* payments.save("pay-1", 0, [taken], metadata);
	yield* sealer.sealNow;

	const rows = yield* sql<{ readonly payload: string }>`
		SELECT payload::text AS payload FROM events
	`;

	const readable = rows.some((row) => row.payload.includes(card));

	yield* say(`    card number in any row of the events table: ${readable}`);

	yield* say("3. A read of the card number is recorded");

	const loaded = yield* withAccess(
		{ actor: "clerk-5", purpose: "refund" },
		payments.load("pay-1"),
	);

	const reads = yield* accesses({ subject: "pay-1" });

	yield* say(
		`    refund of ${loaded.state}; recorded: ${reads.map((record) => `${record.actor} for ${record.purpose}`).join(", ")}`,
	);

	yield* say("4. What is in force, and where each setting came from");

	const settings = yield* describePrivacy();

	for (const entry of settings) {
		const of = entry.category === undefined ? "" : ` (${entry.category})`;
		const serves = entry.clause === undefined ? "" : `, ${entry.clause}`;

		yield* say(
			`    ${entry.setting}${of}: ${JSON.stringify(entry.value)} from ${entry.from}${serves}`,
		);
	}

	return {
		refused: `${finding?.rule} ${finding?.path} ${finding?.clause}`,
		readable,
		total: loaded.state,
		reads: reads.map((record) => record.actor).join(","),
		keepReads: settings.find((entry) => entry.setting === "reads.keep")?.value,
	};
});

const result = await Effect.runPromise(
	Effect.scoped(program).pipe(Effect.provide(App)),
);

if (
	result.refused !== "forbidden-category cvv PCI DSS 3.3.1.2" ||
	result.readable ||
	result.total !== 42 ||
	result.reads !== "clerk-5" ||
	result.keepReads !== "12 months"
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}

await Effect.runPromise(
	say(
		"pciDss(): security code refused at start, card number unreadable, reads recorded",
	),
);
