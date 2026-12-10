import { afterAll, describe, expect, it } from "bun:test";
import { randomBytes } from "node:crypto";
import {
	type DataError,
	type EventTag,
	type TaggedEventStore,
	decide,
	isAppendConditionFailed,
	isSubjectForgotten,
	personal,
	personalTag,
} from "@lemol/framework/core";
import { makeD1TaggedEventStore } from "@lemol/framework/eventstore-d1";
import { makeLibsqlTaggedEventStore } from "@lemol/framework/eventstore-libsql";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeEventTagsTableSql,
	makeEventsTableSql,
	makeSqliteAsyncTaggedEventStore,
	makeSqliteTaggedEventStore,
} from "@lemol/framework/eventstore-sqlite";
import {
	type Erasure,
	encrypted,
	makePseudonyms,
} from "@lemol/framework/privacy";
import {
	installSqliteAsyncErasure,
	installSqliteAsyncSubjectKeys,
	installSqliteErasure,
	installSqliteSubjectKeys,
	layerSqliteAsyncSubjectKeys,
	layerSqliteSubjectKeys,
	makeSqliteAsyncErasure,
	makeSqliteErasure,
} from "@lemol/framework/privacy-sqlite";
import { Effect, Layer, Result, Schema } from "effect";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

afterAll(closeD1);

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

type Store = TaggedEventStore<SignupEvent, number>;

/** One SQLite face, with what a scenario needs of it. */
interface Harness {
	readonly run: <A, E>(effect: Effect.Effect<A, E, any>) => Promise<A>;
	/** A store as another node would make it, on the same database. */
	readonly store: Effect.Effect<Store, DataError, any>;
	readonly erasure: Effect.Effect<Erasure, DataError, any>;
	readonly all: (
		sql: string,
	) => Promise<ReadonlyArray<Readonly<Record<string, unknown>>>>;
	readonly exec: (sql: string) => Promise<void>;
	readonly close: () => void;
}

const register = (store: Store, id: string, email: string) =>
	decide(
		store,
		{ query: takenQuery(email), initial: false, evolve: () => true },
		(taken) =>
			taken
				? Effect.fail({ _tag: "EmailTaken" as const })
				: Effect.succeed([signup(id, email)]),
	);

const forget = (harness: Harness, subject: string) =>
	harness.run(
		Effect.flatMap(harness.erasure, (erasure) =>
			erasure.forget(subject, { reason: "request 1", actor: "dpo" }),
		),
	);

const tagRows = async (harness: Harness) => ({
	tags: (await harness.all("SELECT tag FROM events_tags ORDER BY tag")).map(
		(row) => String(row.tag),
	),
	personal: (
		await harness.all(
			"SELECT tag, subject FROM events_personal_tags ORDER BY tag, subject",
		)
	).map((row) => [String(row.tag), String(row.subject)]),
});

const everyRow = async (harness: Harness) => {
	const tables = await harness.all(
		"SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '_cf_%'",
	);

	const rows: Array<string> = [];

	for (const { name } of tables) {
		for (const row of await harness.all(`SELECT * FROM "${String(name)}"`)) {
			rows.push(
				`${String(name)}: ${JSON.stringify(row, (_, value) =>
					typeof value === "bigint" ? value.toString() : value,
				)}`,
			);
		}
	}

	return rows;
};

const scenarios = (open: () => Promise<Harness>) => {
	it("refuses one of two registrations of one address spelt two ways, and no table holds it", async () => {
		const harness = await open();

		try {
			const first = "  Ada@Example.ORG ";
			const second = "ada@example.org";

			const [node1, node2] = await Promise.all([
				harness.run(harness.store),
				harness.run(harness.store),
			]);

			// Both read before either appends: each decided the address is free.
			const read1 = await harness.run(node1.query(takenQuery(first)));
			const read2 = await harness.run(node2.query(takenQuery(second)));

			expect(read1.events).toHaveLength(0);
			expect(read2.events).toHaveLength(0);

			const outcomes = await Promise.all([
				harness.run(
					Effect.result(
						node1.appendIf([signup("cus-1", first)], {
							failIfEventsMatch: takenQuery(first),
							after: read1.position,
						}),
					),
				),
				harness.run(
					Effect.result(
						node2.appendIf([signup("cus-2", second)], {
							failIfEventsMatch: takenQuery(second),
							after: read2.position,
						}),
					),
				),
			]);

			const refused = outcomes.filter(Result.isFailure);

			expect(refused).toHaveLength(1);
			expect(isAppendConditionFailed(refused[0]!.failure)).toBe(true);

			const again = await harness.run(
				Effect.result(register(node1, "cus-3", "ADA@example.org")),
			);

			expect(Result.isFailure(again)).toBe(true);

			if (Result.isFailure(again)) {
				expect(again.failure).toEqual({ _tag: "EmailTaken" });
			}

			const rows = await everyRow(harness);

			expect(rows.length).toBeGreaterThan(0);
			expect(rows.filter((row) => /ada@example/i.test(row))).toEqual([]);
			expect(rows.some((row) => row.includes(emailTag(second)))).toBe(true);
		} finally {
			harness.close();
		}
	});

	it("frees the address when its subject is forgotten, and leaves no tag of theirs", async () => {
		const harness = await open();

		try {
			const store = await harness.run(harness.store);
			const referral = pseudonyms.pseudonym("email", "referrer:cus-1");

			await harness.run(register(store, "cus-1", "ada@example.org"));
			// cus-3's event carries a tag of cus-1's: it goes with cus-1.
			await harness.run(
				store.appendIf([
					signup("cus-3", "carol@example.org", [
						personalTag(referral, "cus-1"),
					]),
				]),
			);

			const before = await tagRows(harness);

			expect(before.tags).toContain(emailTag("ada@example.org"));
			expect(before.tags).toContain(referral);

			const taken = await harness.run(
				Effect.result(register(store, "cus-2", "Ada@Example.org")),
			);

			expect(Result.isFailure(taken)).toBe(true);

			const forgotten = await forget(harness, "cus-1");

			expect(forgotten.tagsDeleted).toBe(2);

			const after = await tagRows(harness);

			expect(after.tags).not.toContain(emailTag("ada@example.org"));
			expect(after.tags).not.toContain(referral);
			expect(after.tags).toContain("customer:cus-1");
			expect(
				after.personal.filter(([, subject]) => subject === "cus-1"),
			).toEqual([]);

			// cus-3's event is whole, less the tag that was cus-1's.
			const carol = await harness.run(
				store.query({ items: [{ tags: ["customer:cus-3"] }] }),
			);

			expect(carol.events.map((each) => each.tags)).toEqual([
				[emailTag("carol@example.org"), "customer:cus-3"].toSorted(),
			]);

			// The address registers again, from another store too.
			const other = await harness.run(harness.store);

			await harness.run(register(other, "cus-2", "Ada@Example.org"));

			const third = await harness.run(
				Effect.result(register(store, "cus-4", "ada@example.org")),
			);

			expect(Result.isFailure(third)).toBe(true);
			expect((await forget(harness, "cus-1")).tagsDeleted).toBe(0);
		} finally {
			harness.close();
		}
	});

	it("refuses a personal tag of a forgotten subject", async () => {
		const harness = await open();

		try {
			const store = await harness.run(harness.store);

			await harness.run(register(store, "cus-1", "ada@example.org"));
			await forget(harness, "cus-1");

			// The event's own data is cus-5's: only the tag names cus-1.
			const refused = await harness.run(
				Effect.result(
					store.appendIf([
						{
							event: {
								_tag: "CustomerSignedUp",
								id: "cus-5",
								email: "eve@example.org",
							},
							tags: [personalTag(emailTag("ada@example.org"), "cus-1")],
						},
					]),
				),
			);

			expect(Result.isFailure(refused)).toBe(true);

			if (Result.isFailure(refused)) {
				expect(isSubjectForgotten(refused.failure)).toBe(true);
			}

			expect((await tagRows(harness)).tags).not.toContain(
				emailTag("ada@example.org"),
			);
		} finally {
			harness.close();
		}
	});

	it("appends plain tags on a log made before personal tags, and refuses a personal one there", async () => {
		const harness = await open();

		try {
			await harness.exec("DROP TABLE events_personal_tags");

			const store = await harness.run(harness.store);

			await harness.run(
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
			);

			const refused = await harness.run(
				Effect.result(register(store, "cus-2", "bob@example.org")),
			);

			expect(Result.isFailure(refused)).toBe(true);

			if (Result.isFailure(refused)) {
				expect(
					String((refused.failure as { readonly message?: string }).message),
				).toContain("makeEventPersonalTagsTableSql");
			}

			expect((await forget(harness, "cus-1")).tagsDeleted).toBe(0);
		} finally {
			harness.close();
		}
	});
};

describe("pseudonymous tags on synchronous SQLite", () => {
	for (const [name, open] of sqliteDrivers) {
		describe(`driver: ${name}`, () => {
			scenarios(async () => {
				const handle = open();

				handle.db.exec(makeEventsTableSql());
				handle.db.exec(makeEventTagsTableSql());

				const layer = layerSqliteSubjectKeys().pipe(
					Layer.provideMerge(wrapLayer),
					Layer.provideMerge(Layer.succeed(SqliteDatabase, handle.db)),
				);

				const run = <A, E>(effect: Effect.Effect<A, E, any>) =>
					Effect.runPromise(
						Effect.provide(effect, layer) as Effect.Effect<A, E>,
					);

				await run(
					Effect.gen(function* () {
						yield* installSqliteSubjectKeys();
						yield* installSqliteErasure({ sources: [signupSource] });
					}),
				);

				return {
					run,
					store: makeSqliteTaggedEventStore(signupSource),
					erasure: makeSqliteErasure({ sources: [signupSource] }),
					all: async (sql) =>
						handle.db.all(sql) as ReadonlyArray<Record<string, unknown>>,
					exec: async (sql) => handle.db.exec(sql),
					close: handle.close,
				};
			});
		});
	}
});

describe("forget's search for personal tags on SQLite", () => {
	for (const [name, open] of sqliteDrivers) {
		it(`finds a subject's tags by index, scanning neither tags table, on ${name}`, async () => {
			const handle = open();

			try {
				handle.db.exec(makeEventsTableSql());
				handle.db.exec(makeEventTagsTableSql());

				// Every statement forget runs, with its parameters.
				const seen: Array<{ sql: string; params: ReadonlyArray<unknown> }> = [];

				const record =
					<F extends (sql: string, ...params: ReadonlyArray<unknown>) => any>(
						f: F,
					) =>
					(sql: string, ...params: ReadonlyArray<unknown>) => {
						seen.push({ sql, params });

						return f(sql, ...params);
					};

				const db: SqliteDatabase = {
					...handle.db,
					all: record(handle.db.all),
					get: record(handle.db.get),
					run: record(handle.db.run),
				};

				const layer = layerSqliteSubjectKeys().pipe(
					Layer.provideMerge(wrapLayer),
					Layer.provideMerge(Layer.succeed(SqliteDatabase, db)),
				);

				const run = <A, E>(effect: Effect.Effect<A, E, any>) =>
					Effect.runPromise(
						Effect.provide(effect, layer) as Effect.Effect<A, E>,
					);

				await run(
					Effect.gen(function* () {
						yield* installSqliteSubjectKeys();
						yield* installSqliteErasure({ sources: [signupSource] });
					}),
				);

				const store = await run(makeSqliteTaggedEventStore(signupSource));

				await run(register(store, "cus-1", "ada@example.org"));
				seen.length = 0;

				await run(
					Effect.flatMap(
						makeSqliteErasure({ sources: [signupSource] }),
						(erasure) =>
							erasure.forget("cus-1", { reason: "request 1", actor: "dpo" }),
					),
				);

				const deletes = seen.filter(({ sql }) =>
					/^DELETE FROM "?events_(personal_)?tags"?\s/.test(sql),
				);

				expect(deletes).toHaveLength(2);

				for (const { sql, params } of deletes) {
					const plan = (
						handle.db.all(
							`EXPLAIN QUERY PLAN ${sql}`,
							...params,
						) as ReadonlyArray<{
							detail: string;
						}>
					).map((row) => row.detail);

					expect(plan.filter((detail) => detail.startsWith("SCAN"))).toEqual(
						[],
					);
					expect(plan.join("\n")).toContain("events_personal_tags_by_subject");
				}
			} finally {
				handle.close();
			}
		});
	}
});

describe("pseudonymous tags on asynchronous SQLite and D1", () => {
	for (const [name, open] of asyncSqliteDrivers) {
		describe(`driver: ${name}`, () => {
			const makeStore = (db: SqliteAsyncDatabase) => {
				const config = signupSource;
				const made =
					name === "Cloudflare D1"
						? makeD1TaggedEventStore(config)
						: name === "libSQL"
							? makeLibsqlTaggedEventStore(config)
							: makeSqliteAsyncTaggedEventStore(config);

				return Effect.provideService(made, SqliteAsyncDatabase, db);
			};

			it("refuses a personal tag whose subject is forgotten between the append's read and its batch", async () => {
				const handle = await open();

				await handle.db.exec(makeEventsTableSql());
				await handle.db.exec(makeEventTagsTableSql());

				// The first look for a marker misses it, as a read made just
				// before the forget committed would.
				let missed = false;

				const stale: SqliteAsyncDatabase = {
					...handle.db,
					get: (sql, ...params) => {
						if (!missed && sql.includes("'SubjectForgotten'")) {
							missed = true;

							return Promise.resolve(undefined);
						}

						return handle.db.get(sql, ...params);
					},
				};

				const layer = layerSqliteAsyncSubjectKeys().pipe(
					Layer.provideMerge(wrapLayer),
					Layer.provideMerge(Layer.succeed(SqliteAsyncDatabase, handle.db)),
				);

				try {
					await Effect.runPromise(
						Effect.gen(function* () {
							yield* installSqliteAsyncSubjectKeys();
							yield* installSqliteAsyncErasure({ sources: [signupSource] });

							const store = yield* makeStore(handle.db);

							yield* register(store, "cus-1", "ada@example.org");

							const erasure = yield* makeSqliteAsyncErasure({
								sources: [signupSource],
							});

							yield* erasure.forget("cus-1", { reason: "r", actor: "dpo" });

							const late = yield* makeStore(stale);

							const refused = yield* Effect.result(
								late.appendIf([
									{
										event: {
											_tag: "CustomerSignedUp",
											id: "cus-5",
											email: "eve@example.org",
										},
										tags: [
											personalTag(emailTag("ada@example.org"), "cus-1"),
											"customer:cus-5",
										],
									},
								]),
							);

							expect(missed).toBe(true);
							expect(Result.isFailure(refused)).toBe(true);

							if (Result.isFailure(refused)) {
								expect(isSubjectForgotten(refused.failure)).toBe(true);
							}

							const rows = yield* Effect.promise(() =>
								handle.db.all<{ readonly tag: string }>(
									"SELECT tag FROM events_tags",
								),
							);

							expect(rows.map((row) => row.tag)).not.toContain(
								"customer:cus-5",
							);
						}).pipe(Effect.provide(layer)),
					);
				} finally {
					handle.close();
				}
			});

			scenarios(async () => {
				const handle = await open();

				await handle.db.exec(makeEventsTableSql());
				await handle.db.exec(makeEventTagsTableSql());

				const layer = layerSqliteAsyncSubjectKeys().pipe(
					Layer.provideMerge(wrapLayer),
					Layer.provideMerge(Layer.succeed(SqliteAsyncDatabase, handle.db)),
				);

				const run = <A, E>(effect: Effect.Effect<A, E, any>) =>
					Effect.runPromise(
						Effect.provide(effect, layer) as Effect.Effect<A, E>,
					);

				await run(
					Effect.gen(function* () {
						yield* installSqliteAsyncSubjectKeys();
						yield* installSqliteAsyncErasure({ sources: [signupSource] });
					}),
				);

				return {
					run,
					store: makeStore(handle.db),
					erasure: makeSqliteAsyncErasure({ sources: [signupSource] }),
					all: (sql) => handle.db.all<Record<string, unknown>>(sql),
					exec: (sql) => handle.db.exec(sql),
					close: handle.close,
				};
			});
		});
	}
});
