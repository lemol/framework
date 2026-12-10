import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { randomBytes } from "node:crypto";
import {
	type EventTag,
	decide,
	isAppendConditionFailed,
	isSubjectForgotten,
	personal,
	personalTag,
} from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgTaggedEventStore,
} from "@lemol/framework/eventstore-pg";
import {
	type KeyWrap,
	type SubjectKeyStore,
	type SubjectKeys,
	encrypted,
	makePseudonyms,
} from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgSubjectKeys,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import { Effect, Layer, Result, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type PgDriverName,
	type PgFixture,
	type PgNode,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

const CustomerSignedUp = Schema.TaggedStruct("CustomerSignedUp", {
	id: Schema.String,
	email: personal(Schema.String, {
		category: "contact",
		erased: "erased@invalid.example",
	}),
});

type SignupEvent = Schema.Schema.Type<typeof CustomerSignedUp>;

const signupSource = {
	aggregateType: "Signup",
	events: Schema.toCodecJson(CustomerSignedUp),
	schemaVersion: 1,
	subject: "id",
	protect: encrypted(),
} as const;

const pseudonyms = makePseudonyms({
	email: {
		normalize: ["trim", "lower-case"],
		keys: [{ version: 1, key: new Uint8Array(randomBytes(32)) }],
	},
});

const emailTag = (email: string) => pseudonyms.pseudonym("email", email);

const takenQuery = (email: string) => ({
	items: [{ tags: [emailTag(email)] }],
});

const signup = (
	id: string,
	email: string,
	extra: ReadonlyArray<EventTag> = [],
) => ({
	event: { _tag: "CustomerSignedUp", id, email } satisfies SignupEvent,
	tags: [personalTag(emailTag(email), id), `customer:${id}`, ...extra],
});

/** Registers the address unless it is taken: the shape an application writes. */
const register = (id: string, email: string) =>
	Effect.gen(function* () {
		const store = yield* makePgTaggedEventStore(signupSource);

		return yield* decide(
			store,
			{ query: takenQuery(email), initial: false, evolve: () => true },
			(taken) =>
				taken
					? Effect.fail({ _tag: "EmailTaken" as const })
					: Effect.succeed([signup(id, email)]),
		);
	});

type Services = SubjectKeys | SubjectKeyStore | KeyWrap;

const nodeLayer = layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer));

/** Every row of every table in the fixture's schema, as text. */
const everyRow = Effect.gen(function* () {
	const sql = yield* SqlClient;

	const tables = yield* sql<{ readonly name: string }>`
		SELECT table_name AS name FROM information_schema.tables
		WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'
	`;

	const rows: Array<string> = [];

	for (const { name } of tables) {
		const found = yield* sql<{ readonly row: string }>`
			SELECT x::text AS row FROM ${sql(name)} AS x
		`;

		rows.push(...found.map((each) => `${name}: ${each.row}`));
	}

	return rows;
});

const tagRows = Effect.gen(function* () {
	const sql = yield* SqlClient;

	const tags = yield* sql<{ readonly tag: string }>`
		SELECT tag FROM events_tags ORDER BY tag
	`;

	const personalTags = yield* sql<{
		readonly tag: string;
		readonly subject: string;
	}>`SELECT tag, subject FROM events_personal_tags ORDER BY tag, subject`;

	const locks = yield* sql<{ readonly tag: string }>`
		SELECT tag FROM events_tag_locks ORDER BY tag
	`;

	return {
		tags: tags.map((row) => row.tag),
		personal: personalTags.map((row) => [row.tag, row.subject]),
		locks: locks.map((row) => row.tag),
	};
});

describe.skipIf(!pgAvailable)("pseudonymous tags on Postgres", () => {
	for (const driver of pgDrivers as ReadonlyArray<PgDriverName>) {
		describe(`driver: ${driver}`, () => {
			let fixture: PgFixture;
			let node1: PgNode<Services>;
			let node2: PgNode<Services>;

			beforeEach(async () => {
				fixture = await makePgFixture({ driver });
				await fixture.run(
					Effect.gen(function* () {
						yield* installPgEventStore();
						yield* installPgSubjectKeys();
						yield* installPgErasure({ sources: [signupSource] });
					}),
				);
				node1 = await fixture.node(nodeLayer);
				node2 = await fixture.node(nodeLayer);
			});

			afterEach(async () => {
				await fixture.teardown();
			});

			it("refuses one of two registrations of one address spelt two ways on two nodes, and no table holds it", async () => {
				const first = "  Ada@Example.ORG ";
				const second = "ada@example.org";

				expect(emailTag(first)).toBe(emailTag(second));

				// Both read before either appends: each decided the address is free.
				const read = (node: PgNode<Services>, email: string) =>
					node.run(
						Effect.flatMap(makePgTaggedEventStore(signupSource), (store) =>
							store.query(takenQuery(email)),
						),
					);

				const [read1, read2] = await Promise.all([
					read(node1, first),
					read(node2, second),
				]);

				expect(read1.events).toHaveLength(0);
				expect(read2.events).toHaveLength(0);

				const append = (
					node: PgNode<Services>,
					id: string,
					email: string,
					after: typeof read1.position,
				) =>
					node.run(
						Effect.result(
							Effect.flatMap(makePgTaggedEventStore(signupSource), (store) =>
								store.appendIf([signup(id, email)], {
									failIfEventsMatch: takenQuery(email),
									after,
								}),
							),
						),
					);

				const outcomes = await Promise.all([
					append(node1, "cus-1", first, read1.position),
					append(node2, "cus-2", second, read2.position),
				]);

				const refused = outcomes.filter(Result.isFailure);

				expect(refused).toHaveLength(1);
				expect(isAppendConditionFailed(refused[0]!.failure)).toBe(true);

				// Deciding again on a fresh read, the loser is told the address is taken.
				const loser = outcomes[0]!._tag === "Failure" ? "cus-1" : "cus-2";
				const again = await node1.run(
					Effect.result(register(loser, "ADA@example.org")),
				);

				expect(Result.isFailure(again)).toBe(true);

				if (Result.isFailure(again)) {
					expect(again.failure).toEqual({ _tag: "EmailTaken" });
				}

				const rows = await fixture.run(everyRow);

				expect(rows.length).toBeGreaterThan(0);
				expect(rows.filter((row) => /ada@example/i.test(row))).toEqual([]);
				expect(rows.some((row) => row.includes(emailTag(second)))).toBe(true);
			});

			it("frees the address when its subject is forgotten, and leaves no tag of theirs", async () => {
				await node1.run(register("cus-1", "ada@example.org"));

				// cus-3's event carries a tag of cus-1's: it goes with cus-1.
				const referral = pseudonyms.pseudonym("email", "referrer:cus-1");

				await node2.run(
					Effect.flatMap(makePgTaggedEventStore(signupSource), (store) =>
						store.appendIf([
							signup("cus-3", "carol@example.org", [
								personalTag(referral, "cus-1"),
							]),
						]),
					),
				);

				const before = await fixture.run(tagRows);

				expect(before.tags).toContain(emailTag("ada@example.org"));
				expect(before.tags).toContain(referral);
				expect(before.locks).toContain(emailTag("ada@example.org"));

				const taken = await node2.run(
					Effect.result(register("cus-2", "Ada@Example.org")),
				);

				expect(Result.isFailure(taken)).toBe(true);

				const forgotten = await node1.run(
					Effect.flatMap(
						makePgErasure({ sources: [signupSource] }),
						(erasure) =>
							erasure.forget("cus-1", { reason: "request 1", actor: "dpo" }),
					),
				);

				expect(forgotten.tagsDeleted).toBe(2);

				const after = await fixture.run(tagRows);

				expect(after.tags).not.toContain(emailTag("ada@example.org"));
				expect(after.tags).not.toContain(referral);
				expect(after.tags).toContain("customer:cus-1");
				expect(
					after.personal.filter(([, subject]) => subject === "cus-1"),
				).toEqual([]);
				expect(after.locks).not.toContain(emailTag("ada@example.org"));
				expect(after.locks).not.toContain(referral);

				// cus-3's event is whole, less the tag that was cus-1's.
				const carol = await node2.run(
					Effect.flatMap(makePgTaggedEventStore(signupSource), (store) =>
						store.query({ items: [{ tags: ["customer:cus-3"] }] }),
					),
				);

				expect(carol.events.map((each) => each.tags)).toEqual([
					[emailTag("carol@example.org"), "customer:cus-3"].toSorted(),
				]);

				// The address registers again, on either node.
				await node2.run(register("cus-2", "Ada@Example.org"));

				const third = await node1.run(
					Effect.result(register("cus-4", "ada@example.org")),
				);

				expect(Result.isFailure(third)).toBe(true);

				// Forgetting again deletes nothing more.
				const rerun = await node1.run(
					Effect.flatMap(
						makePgErasure({ sources: [signupSource] }),
						(erasure) =>
							erasure.forget("cus-1", { reason: "request 1", actor: "dpo" }),
					),
				);

				expect(rerun.tagsDeleted).toBe(0);
			});

			it("refuses a personal tag of a forgotten subject", async () => {
				await node1.run(register("cus-1", "ada@example.org"));
				await node1.run(
					Effect.flatMap(
						makePgErasure({ sources: [signupSource] }),
						(erasure) =>
							erasure.forget("cus-1", { reason: "request 1", actor: "dpo" }),
					),
				);

				// The event's own data is cus-5's, whose key is live: only the tag
				// names the forgotten subject.
				const refused = await node2.run(
					Effect.result(
						Effect.flatMap(makePgTaggedEventStore(signupSource), (store) =>
							store.appendIf([
								{
									event: {
										_tag: "CustomerSignedUp",
										id: "cus-5",
										email: "eve@example.org",
									},
									tags: [
										personalTag(
											pseudonyms.pseudonym("email", "ada@example.org"),
											"cus-1",
										),
									],
								},
							]),
						),
					),
				);

				expect(Result.isFailure(refused)).toBe(true);

				if (Result.isFailure(refused)) {
					expect(isSubjectForgotten(refused.failure)).toBe(true);
				}

				const rows = await fixture.run(tagRows);

				expect(rows.tags).not.toContain(emailTag("ada@example.org"));
			});

			it("appends plain tags on a log made before personal tags, and refuses a personal one there", async () => {
				await fixture.run(
					Effect.flatMap(
						SqlClient,
						(sql) => sql`DROP TABLE events_personal_tags`,
					),
				);

				await node1.run(
					Effect.flatMap(makePgTaggedEventStore(signupSource), (store) =>
						store.appendIf([
							{
								event: {
									_tag: "CustomerSignedUp",
									id: "cus-1",
									email: "ada@example.org",
								},
								tags: ["customer:cus-1"],
							},
						]),
					),
				);

				const refused = await node1.run(
					Effect.result(register("cus-2", "bob@example.org")),
				);

				expect(Result.isFailure(refused)).toBe(true);

				if (Result.isFailure(refused)) {
					expect(
						String((refused.failure as { readonly message?: string }).message),
					).toContain("makePgEventTagsTableSql");
				}

				// The erasure still forgets on such a log.
				const forgotten = await node1.run(
					Effect.flatMap(
						makePgErasure({ sources: [signupSource] }),
						(erasure) =>
							erasure.forget("cus-1", { reason: "request 1", actor: "dpo" }),
					),
				);

				expect(forgotten.tagsDeleted).toBe(0);
			});
		});
	}
});
