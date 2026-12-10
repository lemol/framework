import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	type DataError,
	type Protection,
	defineProjection,
	on,
	storageError,
} from "@lemol/framework/core";
import {
	installPgEventStore,
	installSchema,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { installPgEventRewrites } from "@lemol/framework/eventstore-pg/rewrite";
import {
	encrypted,
	keptApart,
	keptValuePrefix,
	protectedValuePrefix,
} from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgKeptValues,
	installPgSubjectKeys,
	layerPgKeptValues,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import {
	adoptPgProtection,
	redactPgEvent,
} from "@lemol/framework/privacy-pg/rewrite";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Effect, Exit, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Customer,
	type CustomerEvent,
	CustomerEventUndeclaredCodec,
	CustomerEventV2Codec,
	customerSource,
	customerUpcastersV2,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

const adoptOptions = { reason: "adopt field encryption", actor: "ops-1" };

const emailChanged = (id: string, email: string): CustomerEvent => ({
	_tag: "EmailChanged",
	id,
	email,
});

const referred = (id: string, referrerId: string, referrerName: string) =>
	({
		_tag: "CustomerReferred",
		id,
		referrerId,
		note: "met at the Lisbon fair",
		referrerName,
		comment: "card 4111 1111 1111 1111",
	}) as CustomerEvent;

/** Every value the clear log held that a declaration covers. */
const declaredValues = [
	"Ada",
	"ada@example.org",
	"ada+2@example.org",
	"Bob",
	"bob@example.org",
	"met at the Lisbon fair",
];

/**
 * Whether any unsealed string field in `rows` holds `value`: raw substring
 * checks on serialized payloads false-positive when a 3-letter name ("Ada",
 * "Bob") appears by chance inside a random base64url nonce or ciphertext.
 */
const holdsClear = (
	rows: ReadonlyArray<EventRow>,
	value: string,
	prefix: string,
): boolean =>
	rows.some((row) =>
		Object.values(JSON.parse(row.payload) as Record<string, unknown>).some(
			(field) =>
				typeof field === "string" &&
				!field.startsWith(prefix) &&
				field.includes(value),
		),
	);

const forgotten = (customer: Customer) =>
	customer.name === "" && customer.email === "erased@invalid.example";

/** The same source, before it declared or protected anything. */
const clearRepository = makePgRepository({
	...customerSource,
	events: CustomerEventUndeclaredCodec,
	evolve: evolveCustomer,
	initial: initialCustomer,
});

const sql = Effect.service(SqlClient);

const CUSTOMERS_SQL =
	"CREATE TABLE customers (id TEXT PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL)";

interface EventRow {
	readonly global_seq: string;
	readonly transaction_text: string;
	readonly event_id: string;
	readonly aggregate_id: string;
	readonly version: number;
	readonly event_type: string;
	readonly schema_version: number;
	readonly payload: string;
	readonly metadata: string;
	readonly occurred_at: string;
}

interface RecordRow {
	readonly event_id: string;
	readonly reason: string;
	readonly actor: string;
	readonly payload_hash_before: string;
	readonly payload_hash_after: string;
}

const events = Effect.flatMap(
	sql,
	(sql) =>
		sql<EventRow>`
		SELECT global_seq::text AS global_seq, transaction_id::text AS transaction_text,
			event_id::text AS event_id, aggregate_id, version, event_type, schema_version,
			payload::text AS payload, metadata::text AS metadata, occurred_at::text AS occurred_at
		FROM events WHERE aggregate_type = 'Customer' ORDER BY events.global_seq
	`,
);

const records = Effect.flatMap(
	sql,
	(sql) =>
		sql<RecordRow>`
		SELECT event_id::text AS event_id, reason, actor, payload_hash_before, payload_hash_after
		FROM event_rewrites ORDER BY rewritten_at, event_id
	`,
);

const indexed = Effect.flatMap(
	sql,
	(sql) =>
		sql<{
			readonly event_id: string;
			readonly subject: string;
			readonly paths: string;
		}>`
		SELECT event_id::text AS event_id, subject, paths::text AS paths
		FROM events_subjects ORDER BY event_id, subject
	`,
);

const indexedSubjects = Effect.flatMap(sql, (sql) =>
	Effect.map(
		sql<{ readonly subject: string }>`
			SELECT DISTINCT subject FROM events_subjects ORDER BY subject
		`,
		(rows) => rows.map((row) => row.subject),
	),
);

/**
 * A protection that fails when it seals one subject's event: a run stopped
 * there, part of the way through.
 */
const failingOn = <R>(protect: Protection<R>, subject: string) =>
	({
		_tag: "Protection",
		bind: (target) => {
			const bound = protect.bind(target);

			return {
				...bound,
				transform: Effect.map(bound.transform, (transform) => ({
					...transform,
					encode: (payload, context) =>
						context.aggregateId === subject
							? Effect.fail(storageError("stopped", undefined) as DataError)
							: transform.encode(payload, context),
				})),
			};
		},
	}) satisfies Protection<R>;

/** Each protection a source adopts, and what it needs on Postgres. */
const protections = [
	{
		name: "encrypted",
		protect: encrypted(),
		prefix: protectedValuePrefix,
		install: installPgSubjectKeys(),
		layer: layerPgSubjectKeys({
			cacheFor: "1 hour",
			notifications: false,
		}).pipe(Layer.provideMerge(wrapLayer)),
	},
	{
		name: "keptApart",
		protect: keptApart(),
		prefix: keptValuePrefix,
		install: installPgKeptValues(),
		layer: layerPgKeptValues(),
	},
] as const;

const cases = pgDrivers.flatMap((driver) =>
	protections.map((protection) => [driver, protection] as const),
);

describe.skipIf(!pgAvailable).each(cases)(
	"adoptProtection and redact on Postgres through %s, %o",
	(driver, protection) => {
		const protectedCustomer = {
			...customerSource,
			protect: protection.protect as Protection<any>,
		} as const;

		/** Version 2 keeps the email at `contactEmail`, where version 1 has none. */
		const protectedV2 = {
			...protectedCustomer,
			events: CustomerEventV2Codec,
			schemaVersion: 2,
			upcasters: customerUpcastersV2,
		} as const;

		const customers = makePgRepository({
			...protectedCustomer,
			evolve: evolveCustomer,
			initial: initialCustomer,
		});

		const customersProjection = defineProjection({
			name: "customers",
			on: [
				on(protectedCustomer, {
					CustomerRegistered: (event) =>
						Effect.flatMap(
							sql,
							(sql) =>
								sql`INSERT INTO customers (id, name, email) VALUES (${event.id}, ${event.name}, ${event.email})`,
						),
					EmailChanged: (event) =>
						Effect.flatMap(
							sql,
							(sql) =>
								sql`UPDATE customers SET email = ${event.email} WHERE id = ${event.id}`,
						),
				}),
			],
			forget: (subject) =>
				Effect.flatMap(
					sql,
					(sql) => sql`DELETE FROM customers WHERE id = ${subject}`,
				),
			reset: Effect.flatMap(sql, (sql) => sql`DELETE FROM customers`),
		});

		let pg: PgFixture;
		let node: Awaited<ReturnType<typeof makeNode>>;

		const makeNode = () => pg.node(protection.layer as Layer.Layer<any>);

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(
				Effect.gen(function* () {
					yield* installPgEventStore();
					yield* protection.install;
					yield* installPgErasure({ sources: [protectedCustomer] });
					yield* installPgSubscriptions();
					yield* installPgEventRewrites();
					yield* installSchema([CUSTOMERS_SQL]);
				}),
			);
			node = await makeNode();
		});

		afterEach(() => pg.teardown());

		const run = <A, E>(effect: Effect.Effect<A, E, any>): Promise<A> =>
			node.run(effect as Effect.Effect<A, E, SqlClient>);

		const writeClear = (
			id: string,
			version: number,
			written: ReadonlyArray<CustomerEvent>,
		) =>
			Effect.flatMap(clearRepository, (repository) =>
				Effect.asVoid(repository.save(id, version, written, metadata)),
			);

		const load = (id: string) =>
			Effect.flatMap(customers, (repository) =>
				Effect.map(repository.load(id), (loaded) => loaded.state),
			);

		const rebuild = Effect.gen(function* () {
			const projector = yield* makePgProjector(customersProjection);

			yield* projector.rebuild;

			return yield* Effect.flatMap(
				sql,
				(sql) => sql`SELECT id, name, email FROM customers ORDER BY id`,
			);
		});

		const erasure = makePgErasure({
			sources: [protectedCustomer],
			projections: [customersProjection],
		});

		const forget = (subject: string) =>
			Effect.flatMap(erasure, (each) =>
				each.forget(subject, { reason: "erasure request 17", actor: "dpo-2" }),
			);

		const adopt = (
			options: Parameters<typeof adoptPgProtection>[1],
			source: typeof protectedCustomer | typeof protectedV2 = protectedCustomer,
		) => Effect.exit(adoptPgProtection(source, options));

		const succeeded = <A, E>(exit: Exit.Exit<A, E>): A => {
			if (Exit.isFailure(exit)) throw new Error(String(exit.cause));

			return exit.value;
		};

		const seed = Effect.gen(function* () {
			yield* writeClear("cus-1", 0, [
				registered("cus-1", "Ada", "ada@example.org"),
				emailChanged("cus-1", "ada+2@example.org"),
			]);
			yield* writeClear("cus-2", 0, [
				registered("cus-2", "Bob", "bob@example.org"),
			]);
			yield* writeClear("cus-1", 2, [referred("cus-1", "cus-2", "Bob")]);
		});

		it("seals every declared value in place, keeps load and a rebuild as they were, and lets forget erase what was written before", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const before = yield* events;
					const indexedBefore = yield* indexed;
					const loaded = [yield* load("cus-1"), yield* load("cus-2")];
					const rebuilt = yield* rebuild;

					const adopted = succeeded(
						yield* adopt({
							...adoptOptions,
							batchSize: 2,
							projections: [customersProjection],
						}),
					);

					const after = yield* events;
					const index = yield* indexed;
					const recorded = yield* records;
					const reloaded = [yield* load("cus-1"), yield* load("cus-2")];
					const rebuiltAfter = yield* rebuild;

					// Started again, it finds everything sealed, and seals nothing twice.
					const again = succeeded(yield* adopt(adoptOptions));
					const recordedAgain = (yield* records).length;

					// A run of its own reads every event again, and finds each one
					// already protected.
					const fresh = succeeded(
						yield* adopt({ ...adoptOptions, run: "a second adoption" }),
					);

					const afterFresh = yield* events;
					const recordedFresh = (yield* records).length;

					yield* forget("cus-1");

					const ada = yield* load("cus-1");
					const bob = yield* load("cus-2");
					const table = yield* events;

					return {
						before,
						indexedBefore,
						loaded,
						rebuilt,
						adopted,
						after,
						index,
						recorded,
						reloaded,
						rebuiltAfter,
						again,
						recordedAgain,
						fresh,
						afterFresh,
						recordedFresh,
						ada,
						bob,
						table,
					};
				}),
			);

			expect(
				declaredValues.every((value) =>
					out.before.some((row) => row.payload.includes(value)),
				),
			).toBe(true);
			expect(out.indexedBefore).toHaveLength(0);
			expect(out.adopted).toEqual({
				rewritten: 4,
				stale: ["customers"],
				left: [],
			});

			for (const value of declaredValues) {
				expect(holdsClear(out.after, value, protection.prefix)).toBe(false);
			}

			expect(JSON.parse(out.after[0]!.payload).name).toStartWith(
				protection.prefix,
			);

			// The payload changed and nothing else did.
			expect(out.after.map(({ payload: _payload, ...rest }) => rest)).toEqual(
				out.before.map(({ payload: _payload, ...rest }) => rest),
			);
			expect(JSON.parse(out.after[3]!.payload).comment).toBe(
				"card 4111 1111 1111 1111",
			);

			// Each event has its rows in the subject index, as an append writes.
			expect(
				out.index
					.map((row) => [
						out.after.findIndex((event) => event.event_id === row.event_id),
						row.subject,
						JSON.parse(row.paths),
					])
					.toSorted((a, b) => String(a).localeCompare(String(b))),
			).toEqual([
				[0, "cus-1", ["name", "email", "since"]],
				[1, "cus-1", ["email"]],
				[2, "cus-2", ["name", "email", "since"]],
				[3, "cus-1", ["note"]],
				[3, "cus-2", ["referrerName"]],
			]);

			expect(out.recorded).toHaveLength(4);
			expect(out.recorded.map((row) => row.event_id).toSorted()).toEqual(
				out.after.map((row) => row.event_id).toSorted(),
			);

			for (const row of out.recorded) {
				expect(row).toMatchObject(adoptOptions);
				expect(
					declaredValues.some((value) => JSON.stringify(row).includes(value)),
				).toBe(false);
			}

			expect(out.reloaded).toEqual(out.loaded);
			expect(out.rebuiltAfter).toEqual(out.rebuilt);
			expect(out.again.rewritten).toBe(4);
			expect(out.recordedAgain).toBe(4);
			expect(out.fresh).toMatchObject({ rewritten: 0, left: [] });
			expect(out.recordedFresh).toBe(4);
			expect(out.afterFresh).toEqual(out.after);

			expect(forgotten(out.ada)).toBe(true);
			// The referrer's name in Ada's stream is Bob's, and stays his.
			expect(out.ada.referrerName).toBe("Bob");
			expect(out.bob).toEqual(out.loaded[1]!);
			expect(
				out.table.some((row) => /Ada|ada(\+2)?@example\.org/.test(row.payload)),
			).toBe(false);
		});

		it("stopped halfway and started again, finishes and seals no event twice", async () => {
			const out = await run(
				Effect.gen(function* () {
					for (let n = 1; n <= 6; n++) {
						yield* writeClear(`cus-${n}`, 0, [
							registered(`cus-${n}`, `Name ${n}`, `c${n}@example.org`),
						]);
					}

					const loaded: Array<Customer> = [];

					for (let n = 1; n <= 6; n++) loaded.push(yield* load(`cus-${n}`));

					const stopped = yield* adopt(
						{ ...adoptOptions, batchSize: 2 },
						{
							...protectedCustomer,
							protect: failingOn(protectedCustomer.protect, "cus-4"),
						},
					);

					const recordedAtStop = (yield* records).length;

					const resumed = succeeded(
						yield* adopt({ ...adoptOptions, batchSize: 2 }),
					);

					const recorded = yield* records;
					const after = yield* events;
					const reloaded: Array<Customer> = [];

					for (let n = 1; n <= 6; n++) reloaded.push(yield* load(`cus-${n}`));

					return {
						stopped,
						recordedAtStop,
						resumed,
						recorded,
						after,
						loaded,
						reloaded,
					};
				}),
			);

			expect(Exit.isFailure(out.stopped)).toBe(true);
			expect(out.recordedAtStop).toBe(2);
			expect(out.resumed.rewritten).toBe(6);
			expect(out.recorded).toHaveLength(6);
			expect(new Set(out.recorded.map((row) => row.event_id)).size).toBe(6);

			for (const row of out.after) {
				expect(row.payload).not.toMatch(/Name \d|example\.org/);
			}

			expect(out.reloaded).toEqual(out.loaded);
		});

		it("runs while a protected writer dispatches, none failing or waiting past a bound", async () => {
			const out = await run(
				Effect.gen(function* () {
					for (let n = 1; n <= 12; n++) {
						yield* writeClear(`cus-${n}`, 0, [
							registered(`cus-${n}`, `Name ${n}`, `c${n}@example.org`),
						]);
					}

					const repository = yield* customers;
					const waits: Array<number> = [];

					// New customers, and the ones being adopted.
					const writer = Effect.gen(function* () {
						for (let n = 1; n <= 12; n++) {
							const started = performance.now();

							yield* repository.save(
								`new-${n}`,
								0,
								[registered(`new-${n}`, `New ${n}`, `n${n}@example.org`)],
								metadata,
							);
							yield* repository.save(
								`cus-${n}`,
								1,
								[emailChanged(`cus-${n}`, `c${n}+2@example.org`)],
								metadata,
							);
							waits.push(performance.now() - started);
						}
					});

					const [adopted] = yield* Effect.all(
						[adopt({ ...adoptOptions, batchSize: 2 }), writer],
						{ concurrency: "unbounded" },
					);

					const after = yield* events;
					const loaded: Array<Customer> = [];

					for (let n = 1; n <= 12; n++) {
						loaded.push(yield* load(`cus-${n}`));
						loaded.push(yield* load(`new-${n}`));
					}

					return { adopted: succeeded(adopted), waits, after, loaded };
				}),
			);

			expect(out.adopted.rewritten).toBe(12);
			expect(out.adopted.left).toEqual([]);
			expect(out.waits).toHaveLength(12);
			expect(Math.max(...out.waits)).toBeLessThan(2_000);

			for (const row of out.after) {
				expect(row.payload).not.toMatch(/Name \d|New \d|example\.org/);
			}

			for (let n = 1; n <= 12; n++) {
				expect(out.loaded[2 * (n - 1)]).toMatchObject({
					name: `Name ${n}`,
					email: `c${n}+2@example.org`,
				});
				expect(out.loaded[2 * (n - 1) + 1]).toMatchObject({
					name: `New ${n}`,
					email: `n${n}@example.org`,
				});
			}
		});

		it("leaves an event whose stored shape holds no declared field where the declarations name one, and reports it, without upcasting", async () => {
			const out = await run(
				Effect.gen(function* () {
					// Written at version 1, where the email is `email`; version 2
					// declares it at `contactEmail`.
					yield* writeClear("cus-1", 0, [
						registered("cus-1", "Ada", "ada@example.org"),
						emailChanged("cus-1", "ada+2@example.org"),
					]);

					const before = yield* events;
					const adopted = succeeded(yield* adopt(adoptOptions, protectedV2));

					return { before, adopted, after: yield* events };
				}),
			);

			const [first, second] = out.before;

			expect(out.adopted.rewritten).toBe(1);
			expect(out.adopted.left).toEqual([second!.event_id]);
			expect(holdsClear([out.after[0]!], "Ada", protection.prefix)).toBe(false);
			expect(out.after[0]!.schema_version).toBe(first!.schema_version);
			expect(out.after[1]).toEqual(second!);
		});

		it("writes a forgotten subject's fields as their erased value, sealing the rest", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;
					yield* forget("cus-2");

					succeeded(yield* adopt(adoptOptions));

					const after = yield* events;

					// A run of its own finds the erased fields erased, and the rest sealed.
					const fresh = succeeded(
						yield* adopt({ ...adoptOptions, run: "a second adoption" }),
					);

					return {
						after,
						fresh,
						afterFresh: yield* events,
						ada: yield* load("cus-1"),
						subjects: yield* indexedSubjects,
					};
				}),
			);

			expect(out.fresh).toMatchObject({ rewritten: 0, left: [] });
			expect(out.afterFresh).toEqual(out.after);

			for (const value of declaredValues) {
				expect(holdsClear(out.after, value, protection.prefix)).toBe(false);
			}

			expect(JSON.parse(out.after[2]!.payload)).toMatchObject({
				name: "",
				email: "erased@invalid.example",
			});

			const referral = JSON.parse(out.after[3]!.payload);

			expect(referral.referrerName).toBe("");
			expect(referral.note).toStartWith(protection.prefix);
			expect(out.ada).toMatchObject({
				name: "Ada",
				email: "ada+2@example.org",
				referrerName: "",
			});
			expect(out.subjects).toEqual(["cus-1"]);
		});

		it("seals a field declared after protection was on, and leaves the values already sealed as they were", async () => {
			const out = await run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* seed;
					succeeded(yield* adopt(adoptOptions));

					const [first] = yield* events;
					const sealed = JSON.parse(first!.payload);

					// As if `email` was declared only after the log was protected: the
					// event holds a sealed name beside an email in the clear.
					yield* sql`
						UPDATE events SET payload = ${JSON.stringify({ ...sealed, email: "late@example.org" })}::text::jsonb
						WHERE event_id = ${first!.event_id}::uuid
					`;

					// And its index row, written before `email` was declared, lacks it.
					const row = (yield* indexed).find(
						(each) => each.event_id === first!.event_id,
					)!;

					const full: Array<string> = JSON.parse(row.paths);

					yield* sql`
						UPDATE events_subjects
						SET paths = ${JSON.stringify(full.filter((path) => path !== "email"))}::text::jsonb
						WHERE event_id = ${first!.event_id}::uuid AND subject = ${row.subject}
					`;

					const lacking = (yield* indexed).find(
						(each) => each.event_id === first!.event_id,
					)!;

					const adopted = succeeded(
						yield* adopt({ ...adoptOptions, run: "a second adoption" }),
					);

					const [after] = yield* events;

					return {
						sealed,
						full,
						lacking: JSON.parse(lacking.paths) as Array<string>,
						paths: JSON.parse(
							(yield* indexed).find(
								(each) => each.event_id === first!.event_id,
							)!.paths,
						) as Array<string>,
						adopted,
						after: after!,
						ada: yield* load("cus-1"),
						recorded: (yield* records).length,
					};
				}),
			);

			expect(out.sealed.name).toStartWith(protection.prefix);
			expect(out.sealed.email).toStartWith(protection.prefix);
			expect(out.adopted).toMatchObject({ rewritten: 1, left: [] });
			expect(out.after.payload).not.toContain("late@example.org");

			const resealed = JSON.parse(out.after.payload);

			expect(resealed.email).toStartWith(protection.prefix);
			// The name was sealed already, and is not sealed again.
			expect(resealed.name).toBe(out.sealed.name);
			expect(out.ada).toMatchObject({
				name: "Ada",
				email: "ada+2@example.org",
			});
			expect(out.recorded).toBe(5);
			// The index row names the late field too, as a new event's would.
			expect(out.full).toContain("email");
			expect(out.lacking).not.toContain("email");
			expect(out.paths.toSorted()).toEqual(out.full.toSorted());
		});

		it("seals a restricted subject's fields, and the restriction stands", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const each = yield* erasure;

					yield* each.restrict("cus-2", {
						reason: "accuracy contested",
						actor: "dpo-2",
					});

					const before = yield* each.subjectStatus("cus-2");
					const adopted = succeeded(yield* adopt(adoptOptions));

					return {
						before,
						adopted,
						after: yield* events,
						status: yield* each.subjectStatus("cus-2"),
						subjects: yield* indexedSubjects,
					};
				}),
			);

			expect(out.before).toBe("restricted");
			expect(out.adopted).toMatchObject({ rewritten: 4, left: [] });

			for (const value of declaredValues) {
				expect(holdsClear(out.after, value, protection.prefix)).toBe(false);
			}

			expect(out.status).toBe("restricted");
			expect(out.subjects).toEqual(["cus-1", "cus-2"]);
		});

		it("redacts one path of one event: its position, version and every other event stay, and the record holds no payload", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const before = yield* events;
					const target = before[3]!;

					const redacted = yield* redactPgEvent(target.event_id, ["comment"], {
						reason: "card number in free text",
						actor: "dpo-2",
						sources: [protectedCustomer],
					});

					const after = yield* events;
					const recorded = yield* records;

					// A declared path reads as its declared erased value.
					yield* redactPgEvent(target.event_id, ["note", "referrerName"], {
						reason: "card number in free text",
						actor: "dpo-2",
						sources: [protectedCustomer],
					});

					return {
						before,
						target,
						redacted,
						after,
						recorded,
						last: yield* events,
						recordedLast: (yield* records).length,
					};
				}),
			);

			expect(out.redacted.rewritten).toBe(1);
			expect(out.after.filter((_, index) => index !== 3)).toEqual(
				out.before.filter((_, index) => index !== 3),
			);

			const { payload: _after, ...rest } = out.after[3]!;
			const { payload: _before, ...was } = out.target;

			expect(rest).toEqual(was);
			// Nothing declared at `comment`: it reads as null; the rest stays.
			expect(JSON.parse(out.after[3]!.payload)).toEqual({
				...JSON.parse(out.target.payload),
				comment: null,
			});
			expect(out.recorded).toHaveLength(1);
			expect(out.recorded[0]).toMatchObject({
				event_id: out.target.event_id,
				reason: "card number in free text",
				actor: "dpo-2",
			});
			expect(JSON.stringify(out.recorded[0])).not.toContain("card 4111");
			expect(out.recorded[0]!.payload_hash_before).not.toBe(
				out.recorded[0]!.payload_hash_after,
			);
			expect(JSON.parse(out.last[3]!.payload)).toMatchObject({
				note: "",
				referrerName: "",
				comment: null,
			});
			expect(out.recordedLast).toBe(2);
		});

		it("refuses a path that reaches nothing, and an event that is not there", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const [first] = yield* events;
					const options = {
						reason: "typo",
						actor: "dpo-2",
						sources: [protectedCustomer],
					};

					return {
						path: yield* Effect.exit(
							redactPgEvent(first!.event_id, ["nickname"], options),
						),
						missing: yield* Effect.exit(
							redactPgEvent(crypto.randomUUID(), ["name"], options),
						),
						malformed: yield* Effect.exit(
							redactPgEvent("no-such-event", ["name"], options),
						),
						recorded: (yield* records).length,
						count: (yield* events).length,
					};
				}),
			);

			expect(Exit.isFailure(out.path)).toBe(true);
			expect(Exit.isFailure(out.missing)).toBe(true);
			expect(Exit.isFailure(out.malformed)).toBe(true);
			expect(out.recorded).toBe(0);
			expect(out.count).toBe(4);
		});
	},
);
