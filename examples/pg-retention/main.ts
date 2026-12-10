/**
 * Retention on Postgres, on a test clock: data ends by rule without anyone
 * asking, an erasure waits for a duty to keep, and a hold stops both.
 *
 *   bun examples/pg-retention/main.ts
 *   PG_DRIVER=bun bun examples/pg-retention/main.ts
 *
 * The customer source declares one rule: invoices are kept at least a year
 * after the account closes, and two years after it the customer is
 * forgotten. Three customers register and close their accounts on the same
 * day.
 *
 * - Ada asks nothing. Two years on, the sweeper forgets her by the rule.
 * - Bob asks to be erased two months in. Inside the minimum, `forget` does
 *   not erase: it restricts him and records the request deferred until the
 *   minimum ends, and the sweeper erases him on that date.
 * - Cy is under a legal hold. His request is refused with `OnHold` and
 *   recorded; the ledger shows it held. The sweeper leaves him alone, past
 *   his minimum and past his rule, until the hold is released; the next
 *   sweep erases him.
 *
 * How long to keep anything is the application's decision: the periods here
 * are the example's, not advice.
 */
import { randomBytes } from "node:crypto";
import { personal } from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { encrypted, layerLocalKeyWrap } from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgSubjectKeys,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import { Config, Effect, Layer, Redacted, Schema } from "effect";
import { TestClock } from "effect/testing";
import { say } from "../bank/domain";
import { layerExampleDatabase } from "../bank/pg";

const CustomerRegistered = Schema.TaggedStruct("CustomerRegistered", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
	email: personal(Schema.String, {
		category: "contact",
		erased: "erased@invalid.example",
	}),
});

const AccountClosed = Schema.TaggedStruct("AccountClosed", {
	id: Schema.String,
});

const CustomerEvent = Schema.Union([CustomerRegistered, AccountClosed]);

type CustomerEvent = Schema.Schema.Type<typeof CustomerEvent>;

interface Customer {
	readonly name: string;
	readonly open: boolean;
}

const customerSource = {
	aggregateType: "Customer",
	events: Schema.toCodecJson(CustomerEvent),
	schemaVersion: 1,
	subject: "id",
	protect: encrypted(),
	retention: {
		// Invoices are kept a year; two years after the close, the customer
		// is forgotten.
		keepAtLeast: "1 year",
		after: "2 years",
		from: { event: "AccountClosed" },
		then: "forget-subject",
	},
} as const;

const sources = [customerSource];

const makeCustomers = makePgRepository({
	...customerSource,
	evolve: (state: Customer, event: CustomerEvent): Customer =>
		event._tag === "CustomerRegistered"
			? { name: event.name, open: true }
			: { ...state, open: false },
	initial: (): Customer => ({ name: "", open: false }),
});

const metadata = {
	correlationId: "retention",
	causationId: "retention",
	actor: null,
};

const request = { reason: "erasure request", actor: "dpo-1" };
const claim = { reason: "claim 2026-114", actor: "legal-1" };

const SubjectKeysLive = layerPgSubjectKeys({ cacheFor: "30 seconds" }).pipe(
	Layer.provideMerge(
		layerLocalKeyWrap(
			Config.succeed(Redacted.make(randomBytes(32).toString("base64"))),
			"master-1",
		).pipe(Layer.orDie),
	),
);

const program = Effect.gen(function* () {
	yield* installPgEventStore();
	yield* installPgSubjectKeys();
	yield* installPgErasure({ sources });

	yield* TestClock.setTime(Date.parse("2026-01-01T00:00:00.000Z"));

	const customers = yield* makeCustomers;
	const erasure = yield* makePgErasure({ sources });

	for (const [id, name] of [
		["cus-1", "Ada"],
		["cus-2", "Bob"],
		["cus-3", "Cy"],
	] as const) {
		yield* customers.save(
			id,
			0,
			[
				{
					_tag: "CustomerRegistered",
					id,
					name,
					email: `${name.toLowerCase()}@example.org`,
				},
				{ _tag: "AccountClosed", id },
			],
			metadata,
		);
	}

	yield* say("three customers registered and closed on 2026-01-01");

	const hold = yield* erasure.placeHold({ subject: "cus-3" }, claim);

	yield* say(`hold on cus-3: ${hold.reason} by ${hold.actor}`);

	yield* TestClock.setTime(Date.parse("2026-03-01T00:00:00.000Z"));

	const bob = yield* erasure.forget("cus-2", request);

	yield* say(
		`cus-2 asks early: ${bob.status} until ${bob.status === "deferred" ? bob.until : "-"}, restricted: ${yield* erasure.subjectStatus("cus-2")}`,
	);

	const cy = yield* Effect.flip(erasure.forget("cus-3", request));

	yield* say(
		`cus-3 asks: ${cy._tag}${"reason" in cy ? ` (${cy.reason})` : ""}`,
	);

	const ledger = (yield* erasure.erasureRequests())
		.map((entry) => `${entry.subject} ${entry.status}`)
		.join(", ");

	yield* say(`ledger: ${ledger}`);

	yield* TestClock.setTime(Date.parse("2027-01-01T00:00:00.000Z"));

	const first = yield* erasure.sweepRetention();

	yield* say(
		`2027-01-01 sweep: ${first.map((action) => `${action.then} ${"subject" in action ? action.subject : ""}`).join(", ")}`,
	);

	yield* TestClock.setTime(Date.parse("2028-01-01T00:00:00.000Z"));

	const due = yield* erasure.retentionDue();
	const second = yield* erasure.sweepRetention();
	const cyWhileHeld = (yield* customers.load("cus-3")).state.name;

	yield* say(
		`2028-01-01 sweep: ${second.map((action) => `${action.then} ${"subject" in action ? action.subject : ""}`).join(", ")}; cus-3 still reads ${cyWhileHeld}`,
	);

	yield* erasure.releaseHold({ subject: "cus-3" }, claim);

	const third = yield* erasure.sweepRetention();

	yield* say(
		`after release: ${third.map((action) => `${action.then} ${"subject" in action ? action.subject : ""}`).join(", ")}`,
	);

	const statuses = [
		yield* erasure.subjectStatus("cus-1"),
		yield* erasure.subjectStatus("cus-2"),
		yield* erasure.subjectStatus("cus-3"),
	];

	const done = (yield* erasure.erasureRequests({ status: "done" }))
		.map((entry) => entry.subject)
		.join(", ");

	yield* say(`forgotten: ${statuses.join(", ")}; done: ${done}`);

	return {
		bob: bob.status === "deferred" ? bob.until : bob.status,
		cy: cy._tag,
		ledger,
		first: first.map(
			(action) => `${action.then}:${"subject" in action ? action.subject : ""}`,
		),
		due: due.length,
		second: second.map(
			(action) => `${action.then}:${"subject" in action ? action.subject : ""}`,
		),
		cyWhileHeld,
		third: third.map(
			(action) => `${action.then}:${"subject" in action ? action.subject : ""}`,
		),
		statuses,
		done,
		names: [
			(yield* customers.load("cus-1")).state.name,
			(yield* customers.load("cus-2")).state.name,
			(yield* customers.load("cus-3")).state.name,
		],
	};
});

const result = await Effect.runPromise(
	program.pipe(
		Effect.provide(SubjectKeysLive),
		Effect.provide(TestClock.layer()),
		Effect.provide(layerExampleDatabase("example_pg_retention")),
	),
);

if (
	result.bob !== "2027-01-01T00:00:00.000Z" ||
	result.cy !== "OnHold" ||
	result.ledger !== "cus-2 deferred, cus-3 held" ||
	result.first.join() !== "forget-deferred:cus-2" ||
	result.due !== 1 ||
	result.second.join() !== "forget-subject:cus-1" ||
	result.cyWhileHeld !== "Cy" ||
	result.third.join() !== "forget-deferred:cus-3" ||
	result.statuses.some((status) => status !== "forgotten") ||
	result.names.some((name) => name !== "")
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}

await Effect.runPromise(say("retention: swept by rule, deferred, held"));
