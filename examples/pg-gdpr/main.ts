/**
 * What `gdpr()` turns on, in one line of wiring, on Postgres.
 *
 *   bun examples/pg-gdpr/main.ts
 *   PG_DRIVER=bun bun examples/pg-gdpr/main.ts
 *
 * Shows: a club's members, whose name and email are declared, and a roster
 * read model. The privacy wiring is `layerPrivacy(gdpr({ retention }))`,
 * given the subject keys: the repository states no protection and no
 * retention, and takes both from the preset. The erasure does not yet take
 * a source's protection from the preset: it is installed with the retention
 * and made with the protection and the retention, a second place, until it
 * does. The events table holds no name or email; a second repository that turns protection off is refused at
 * start, naming the source and the clause it falls short of (a roster with
 * no `forget` hook never gets that far: `defineProjection` refuses it where
 * it is written); `forget` erases a member, the roster drops them
 * at the marker, and the scrub the preset turns on leaves no ciphertext of
 * theirs in the events table. Then `describePrivacy` lists what is in force
 * and where each setting came from.
 *
 * A preset serves the clauses it names. It does not make an application
 * compliant: the guide's page for `gdpr()` lists what the regulation asks
 * that no setting can provide.
 */
import { randomBytes } from "node:crypto";
import {
	type PolicyViolation,
	defineProjection,
	on,
	personal,
	unprotected,
} from "@lemol/framework/core";
import {
	installPgEventStore,
	installSchema,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	describePrivacy,
	encrypted,
	gdpr,
	layerLocalKeyWrap,
	layerPrivacy,
} from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgSubjectKeys,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Cause, Config, Effect, Exit, Layer, Redacted, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { say } from "../bank/domain";
import { layerExampleDatabase } from "../bank/pg";

const Joined = Schema.TaggedStruct("Joined", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
	email: personal(Schema.String, {
		category: "contact",
		erased: "erased@invalid.example",
	}),
});

const MemberEvent = Schema.Union([Joined]);
type MemberEvent = Schema.Schema.Type<typeof MemberEvent>;

// No `protect`, no `retention`: both come from the preset.
const memberSource = {
	aggregateType: "Member",
	events: Schema.toCodecJson(MemberEvent),
	schemaVersion: 1,
	subject: "id",
} as const;

const members = makePgRepository({
	...memberSource,
	initial: () => ({ name: "", email: "" }),
	evolve: (_member: { readonly name: string }, event: MemberEvent) => ({
		name: event.name,
		email: event.email,
	}),
});

const sqlClient = Effect.service(SqlClient);

const joined = {
	Joined: (event: MemberEvent) =>
		Effect.flatMap(
			sqlClient,
			(sql) =>
				sql`INSERT INTO roster (id, name) VALUES (${event.id}, ${event.name})`,
		),
};

const roster = defineProjection({
	name: "roster",
	on: [on(memberSource, joined)],
	forget: (subject) =>
		Effect.flatMap(
			sqlClient,
			(sql) => sql`DELETE FROM roster WHERE id = ${subject}`,
		),
});

const retention = {
	after: "3 years",
	from: "last-event",
	then: "forget-subject",
} as const;

const Keys = layerPgSubjectKeys().pipe(
	Layer.provideMerge(
		layerLocalKeyWrap(
			Config.succeed(Redacted.make(randomBytes(32).toString("base64"))),
			"master-1",
		).pipe(Layer.orDie),
	),
);

// The one line: everything built under it takes its settings from gdpr(),
// but the erasure, which is still told the protection (step 4).
const Privacy = layerPrivacy(gdpr({ retention })).pipe(
	Layer.provideMerge(Keys),
);

const metadata = { correlationId: "join", causationId: "", actor: null };

const program = Effect.gen(function* () {
	yield* installPgEventStore();
	yield* installPgSubscriptions();
	yield* installPgSubjectKeys();
	yield* installPgErasure({ sources: [{ ...memberSource, retention }] });
	yield* installSchema([
		"CREATE TABLE roster (id TEXT PRIMARY KEY, name TEXT NOT NULL)",
	]);

	const sql = yield* SqlClient;
	const repository = yield* members;

	yield* say("1. Two members join; the repository states no protection");

	for (const [id, name, email] of [
		["mem-1", "Ada Lovelace", "ada@example.org"],
		["mem-2", "Grace Hopper", "grace@example.org"],
	] as const) {
		yield* repository.save(
			id,
			0,
			[{ _tag: "Joined", id, name, email }],
			metadata,
		);
	}

	const stored = yield* sql<{ readonly payload: string }>`
		SELECT payload::text AS payload FROM events WHERE aggregate_type = 'Member'
	`;

	const inClear = stored.some((row) =>
		/Lovelace|Hopper|@example\.org/.test(row.payload),
	);

	const sealed = stored.every((row) => row.payload.includes("pd1."));

	yield* say(`    names or emails in the events table: ${inClear}`);
	yield* say(`    every member event sealed: ${sealed}`);

	yield* say("2. A source that turns protection off is refused at start");

	// Weaker than the preset, and not a setting that may be weakened.
	const refused = yield* Effect.exit(
		makePgRepository({
			...memberSource,
			aggregateType: "Guest",
			protect: unprotected(),
			initial: () => 0,
			evolve: (count: number) => count + 1,
		}),
	);

	const finding = Exit.isFailure(refused)
		? (Cause.squash(refused.cause) as PolicyViolation).findings?.[0]
		: undefined;

	yield* say(
		`    refused: ${finding?.rule} at ${finding?.source}.${finding?.path} (${finding?.clause})`,
	);

	yield* say("3. The roster with its hook starts, and catches up");

	const projector = yield* makePgProjector(roster);

	yield* projector.catchUp;

	const readRoster = sql<{ readonly id: string; readonly name: string }>`
		SELECT id, name FROM roster ORDER BY id
	`;

	const before = yield* readRoster;

	yield* say(`    roster: ${before.map((row) => row.name).join(", ")}`);

	yield* say("4. mem-1 is forgotten: erased, and scrubbed");

	// The erasure is not yet given a source's protection by the preset, so
	// it is told the one the repository took: the first gdpr() allows.
	const erasure = yield* makePgErasure({
		sources: [{ ...memberSource, protect: encrypted(), retention }],
	});

	const outcome = yield* erasure.forget("mem-1", {
		reason: "erasure request 2026-31",
		actor: "dpo-1",
	});

	yield* projector.catchUp;

	const after = yield* readRoster;
	const loaded = yield* repository.load("mem-1");

	const left = yield* sql<{ readonly payload: string }>`
		SELECT payload::text AS payload FROM events
		WHERE aggregate_type = 'Member' AND aggregate_id = 'mem-1'
	`;

	const ciphertextLeft = left.some((row) => row.payload.includes("pd1."));
	const grace = yield* repository.load("mem-2");

	yield* say(
		`    ${outcome.status}; roster: ${after.map((row) => row.name).join(", ")}`,
	);
	yield* say(
		`    mem-1 loads erased: (${loaded.state.name}, ${loaded.state.email})`,
	);
	yield* say(`    ciphertext of mem-1 in the events table: ${ciphertextLeft}`);
	yield* say(`    mem-2 intact: ${grace.state.name} (${grace.state.email})`);

	yield* say("5. What is in force, and where each setting came from");

	const described = yield* describePrivacy();

	for (const entry of described) {
		const at = entry.place === undefined ? "" : ` at ${entry.place}`;
		const serves = entry.clause === undefined ? "" : `, ${entry.clause}`;

		yield* say(
			`    ${entry.setting}: ${JSON.stringify(entry.value)} from ${entry.from}${at}${serves}`,
		);
	}

	const valueOf = (setting: string) =>
		described.find((entry) => entry.setting === setting && !entry.place)?.value;

	return {
		inClear,
		sealed,
		refused: `${finding?.source} ${finding?.clause}`,
		before: before.map((row) => row.id).join(","),
		outcome: outcome.status,
		after: after.map((row) => row.id).join(","),
		erasedName: loaded.state.name,
		ciphertextLeft,
		grace: grace.state.name,
		failureText: valueOf("failure-text"),
		spans: valueOf("spans.aggregate-id"),
		scrub: valueOf("forget.scrub"),
		retention: described.find((entry) => entry.setting === "retention.rule")
			?.from,
	};
});

const result = await Effect.runPromise(
	Effect.scoped(program).pipe(
		Effect.provide(
			Privacy.pipe(Layer.provideMerge(layerExampleDatabase("example_pg_gdpr"))),
		),
	),
);

if (
	result.inClear ||
	!result.sealed ||
	result.refused !== "Guest GDPR Art. 32(1)(a)" ||
	result.before !== "mem-1,mem-2" ||
	result.outcome !== "forgotten" ||
	result.after !== "mem-2" ||
	result.erasedName !== "" ||
	result.ciphertextLeft ||
	result.grace !== "Grace Hopper" ||
	result.failureText !== "safe" ||
	result.spans !== "hashed" ||
	result.scrub !== true ||
	result.retention !== "option"
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}

await Effect.runPromise(
	say("gdpr(): sealed, weakening refused at start, forgotten and scrubbed"),
);
