import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { defineProjection, on } from "@lemol/framework/core";
import {
	installPgEventStore,
	installSchema,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { SubjectKeyStore, encrypted } from "@lemol/framework/privacy";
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
import { Effect, Layer, Result } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type CustomerEvent,
	CustomerState,
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import {
	type PgDriverName,
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

const protectedCustomer = { ...customerSource, protect: encrypted() } as const;

const customerConfig = {
	...protectedCustomer,
	snapshots: { codec: CustomerState, schemaVersion: 1, every: 2 },
} as const;

const makeCustomerRepository = makePgRepository({
	...customerConfig,
	evolve: evolveCustomer,
	initial: initialCustomer,
});

const emailChanged = (id: string, email: string): CustomerEvent => ({
	_tag: "EmailChanged",
	id,
	email,
});

const referred = (id: string, referrerId: string): CustomerEvent => ({
	_tag: "CustomerReferred",
	id,
	referrerId,
	note: "met at the fair",
	referrerName: "Ada",
	comment: "",
});

const forgetOptions = { reason: "erasure request 17", actor: "dpo-2" };

const sqlClient = Effect.service(SqlClient);

const CUSTOMERS_SQL =
	"CREATE TABLE customers (id TEXT PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL, referrer TEXT)";

const customersProjection = defineProjection({
	name: "customers",
	on: [
		on(protectedCustomer, {
			CustomerRegistered: (event) =>
				Effect.flatMap(
					sqlClient,
					(sql) =>
						sql`INSERT INTO customers (id, name, email) VALUES (${event.id}, ${event.name}, ${event.email})`,
				),
			EmailChanged: (event) =>
				Effect.flatMap(
					sqlClient,
					(sql) =>
						sql`UPDATE customers SET email = ${event.email} WHERE id = ${event.id}`,
				),
			CustomerReferred: (event) =>
				Effect.flatMap(
					sqlClient,
					(sql) =>
						sql`UPDATE customers SET referrer = ${event.referrerName} WHERE id = ${event.id}`,
				),
		}),
	],
	forget: (subject) =>
		Effect.flatMap(
			sqlClient,
			(sql) => sql`DELETE FROM customers WHERE id = ${subject}`,
		),
	reset: Effect.flatMap(sqlClient, (sql) => sql`DELETE FROM customers`),
});

const readCustomers = Effect.flatMap(
	sqlClient,
	(sql) =>
		sql<{
			readonly id: string;
			readonly name: string;
			readonly email: string;
			readonly referrer: string | null;
		}>`SELECT id, name, email, referrer FROM customers ORDER BY id`,
);

const keysLayer = layerPgSubjectKeys({
	cacheFor: "1 hour",
	notifications: false,
}).pipe(Layer.provideMerge(wrapLayer));

/** Ada with three events, and Bob, whose referral names her. */
const seed = Effect.gen(function* () {
	const customers = yield* makeCustomerRepository;

	yield* customers.save(
		"cus-1",
		0,
		[registered("cus-1", "Ada", "ada@example.org")],
		metadata,
	);
	yield* customers.save(
		"cus-1",
		1,
		[emailChanged("cus-1", "ada+2@example.org")],
		metadata,
	);
	yield* customers.save(
		"cus-1",
		2,
		[emailChanged("cus-1", "ada+3@example.org")],
		metadata,
	);
	yield* customers.save(
		"cus-2",
		0,
		[registered("cus-2", "Bob", "bob@example.org")],
		metadata,
	);
	yield* customers.save("cus-2", 1, [referred("cus-2", "cus-1")], metadata);

	return customers;
});

/** The key ids each subject's values are sealed under. */
const keyIdsOf = (subject: string) =>
	Effect.flatMap(Effect.service(SubjectKeyStore), (store) =>
		Effect.map(store.versions(subject), (rows) => rows.map((row) => row.keyId)),
	);

/** How many stored payloads hold a value sealed under one of these keys. */
const sealedUnder = (keyIds: ReadonlyArray<string>) =>
	Effect.flatMap(sqlClient, (sql) =>
		Effect.map(
			sql<{
				readonly payload: string;
			}>`SELECT payload::text AS payload FROM events`,
			(rows) =>
				rows.filter((row) =>
					keyIds.some((keyId) => row.payload.includes(`pd1.A256GCM.${keyId}.`)),
				).length,
		),
	);

const records = Effect.flatMap(sqlClient, (sql) =>
	Effect.map(
		sql<{
			readonly reason: string;
			readonly actor: string;
		}>`SELECT reason, actor FROM event_rewrites ORDER BY rewritten_at`,
		(rows) => rows.map((row) => [row.reason, row.actor] as const),
	),
);

const install = (pg: PgFixture) =>
	pg.run(
		Effect.gen(function* () {
			yield* installPgEventStore();
			yield* installPgSubjectKeys();
			yield* installPgErasure({ sources: [customerConfig] });
			yield* installPgSubscriptions();
			yield* installSchema([CUSTOMERS_SQL]);
		}),
	);

describe.skipIf(!pgAvailable)("forget with scrub on Postgres", () => {
	for (const driver of pgDrivers) {
		describe(`through ${driver}`, () => {
			let pg: PgFixture;

			beforeEach(async () => {
				pg = await makePgFixture({ driver: driver as PgDriverName });
				await install(pg);
			});

			afterEach(() => pg.teardown());

			it("overwrites every value sealed under the subject's keys, and load and a rebuild read as after a plain forget", async () => {
				const node = await pg.node(keysLayer);

				const result = await node.run(
					Effect.gen(function* () {
						const customers = yield* seed;
						const projector = yield* makePgProjector(customersProjection);
						const erasure = yield* makePgErasure({
							sources: [customerConfig],
						});

						const ada = yield* keyIdsOf("cus-1");
						const bob = yield* keyIdsOf("cus-2");

						const plain = yield* erasure.forget("cus-1", forgetOptions);
						const plainAda = yield* customers.load("cus-1");
						const plainBob = yield* customers.load("cus-2");

						yield* projector.rebuild;

						const plainRows = yield* readCustomers;
						const plainVerified = yield* erasure.verifyForgotten("cus-1");
						const sealedBefore = yield* sealedUnder(ada);

						const scrubbed = yield* erasure.forget("cus-1", {
							...forgetOptions,
							scrub: true,
						});

						const scrubbedAda = yield* customers.load("cus-1");
						const scrubbedBob = yield* customers.load("cus-2");

						yield* projector.rebuild;

						const scrubbedRows = yield* readCustomers;
						const verified = yield* erasure.verifyForgotten("cus-1");

						return {
							plain,
							plainAda,
							plainBob,
							plainRows,
							plainVerified,
							sealedBefore,
							scrubbed,
							scrubbedAda,
							scrubbedBob,
							scrubbedRows,
							verified,
							sealedAfter: yield* sealedUnder(ada),
							bobSealed: yield* sealedUnder(bob),
							records: yield* records,
						};
					}),
				);

				expect(result.plain.scrubbed).toBeUndefined();
				expect(result.plainVerified.remaining).toEqual([]);
				expect(result.sealedBefore).toBe(4);
				expect(result.scrubbed).toMatchObject({
					appended: false,
					scrubbed: 4,
				});
				expect(result.sealedAfter).toBe(0);
				expect(result.bobSealed).toBe(2);
				expect(result.scrubbedAda).toEqual(result.plainAda);
				expect(result.scrubbedBob).toEqual(result.plainBob);
				expect(result.scrubbedBob.state.name).toBe("Bob");
				expect(result.scrubbedBob.state.referrerName).toBe("");
				expect(result.scrubbedRows).toEqual(result.plainRows);
				expect(result.verified.remaining).toEqual([]);
				expect(result.verified.request?.scrub).toBe(true);
				expect(result.records).toEqual(
					Array.from({ length: 4 }, () => [forgetOptions.reason, "dpo-2"]),
				);
			});

			it("names an event that still holds a sealed value once a scrub was asked for, and not before", async () => {
				const node = await pg.node(keysLayer);

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* seed;

						const erasure = yield* makePgErasure({
							sources: [customerConfig],
						});

						const [kept] = yield* sql<{
							readonly event_id: string;
							readonly payload: string;
						}>`
							SELECT event_id::text AS event_id, payload::text AS payload FROM events
							WHERE aggregate_id = 'cus-1' AND version = 2
						`;

						yield* erasure.forget("cus-1", { ...forgetOptions, scrub: true });

						const scrubbed = yield* erasure.verifyForgotten("cus-1");

						yield* sql`
							UPDATE events SET payload = ${kept!.payload}::text::jsonb
							WHERE event_id = ${kept!.event_id}::uuid
						`;

						const putBack = yield* erasure.verifyForgotten("cus-1");

						return { eventId: kept!.event_id, scrubbed, putBack };
					}),
				);

				expect(result.scrubbed.remaining).toEqual([]);
				expect(result.putBack.remaining).toEqual([
					{
						kind: "event",
						eventId: result.eventId,
						aggregate: ["Customer", "cus-1"],
						reason: "sealed",
					},
				]);
			});

			it("finishes when run again after it was stopped halfway", async () => {
				const node = await pg.node(keysLayer);

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* seed;

						const erasure = yield* makePgErasure({
							sources: [customerConfig],
							scrubBatchSize: 1,
						});

						const ada = yield* keyIdsOf("cus-1");

						// The third of Ada's events refuses to change, once.
						yield* sql.unsafe(`
							CREATE FUNCTION stop_scrub() RETURNS trigger LANGUAGE plpgsql AS $$
							BEGIN RAISE EXCEPTION 'stopped halfway'; END $$
						`);
						yield* sql.unsafe(`
							CREATE TRIGGER stop_scrub BEFORE UPDATE ON events FOR EACH ROW
							WHEN (OLD.aggregate_id = 'cus-1' AND OLD.version = 3)
							EXECUTE FUNCTION stop_scrub()
						`);

						const stopped = yield* Effect.result(
							erasure.forget("cus-1", { ...forgetOptions, scrub: true }),
						);

						const halfway = yield* sealedUnder(ada);
						const named = yield* erasure.verifyForgotten("cus-1");

						yield* sql.unsafe("DROP TRIGGER stop_scrub ON events");

						// Run again without the option: the ledger keeps the ask.
						const finished = yield* erasure.forget("cus-1", forgetOptions);

						return {
							stopped,
							halfway,
							named,
							finished,
							after: yield* sealedUnder(ada),
							verified: yield* erasure.verifyForgotten("cus-1"),
							records: (yield* records).length,
						};
					}),
				);

				expect(Result.isFailure(result.stopped)).toBe(true);
				expect(result.halfway).toBe(2);
				expect(
					result.named.remaining.map((entry) => entry.reason).toSorted(),
				).toEqual(["sealed", "sealed"]);
				expect(result.finished.scrubbed).toBe(4);
				expect(result.after).toBe(0);
				expect(result.verified.remaining).toEqual([]);
				expect(result.records).toBe(4);
			});

			it("leaves out a source whose retention rule keeps its records whole", async () => {
				const kept = {
					...customerConfig,
					retention: {
						after: "10 years",
						from: "event",
						then: "forget-subject",
						scrub: false,
					},
				} as const;

				const node = await pg.node(keysLayer);

				const result = await node.run(
					Effect.gen(function* () {
						yield* seed;

						const erasure = yield* makePgErasure({ sources: [kept] });
						const ada = yield* keyIdsOf("cus-1");

						const forgotten = yield* erasure.forget("cus-1", {
							...forgetOptions,
							scrub: true,
						});

						return {
							forgotten,
							sealed: yield* sealedUnder(ada),
							verified: yield* erasure.verifyForgotten("cus-1"),
						};
					}),
				);

				expect(result.forgotten.scrubbed).toBe(0);
				expect(result.sealed).toBe(4);
				expect(result.verified.remaining).toEqual([]);
			});
		});
	}
});
