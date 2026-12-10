import { describe, expect, it } from "bun:test";
import {
	type EventMetadata,
	defineProjection,
	on,
	personal,
} from "@lemol/framework/core";
import {
	installPgEventStore,
	installSchema,
	makePgEventStoreReader,
	makePgRepository,
	makePgTaggedEventStore,
} from "@lemol/framework/eventstore-pg";
import { makePgEventSubjectsTableSql } from "@lemol/framework/eventstore-pg";
import { SubjectKeys, encrypted } from "@lemol/framework/privacy";
import {
	installPgSubjectKeys,
	layerPgSubjectKeys,
	makePgSubjectIndex,
} from "@lemol/framework/privacy-pg";
import { Effect, Layer, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type CustomerEvent,
	customerSource,
	customerUpcastersV2,
	CustomerEventV2Codec,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import { makePgFixture, pgAvailable, pgDrivers } from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

const protectedCustomer = { ...customerSource, protect: encrypted() } as const;
const protectedTagged = {
	aggregateType: "TaggedCustomer",
	events: customerSource.events,
	schemaVersion: 1,
	subject: "id",
	protect: encrypted(),
} as const;

const referred = (id: string, referrerId: string): CustomerEvent => ({
	_tag: "CustomerReferred",
	id,
	referrerId,
	note: "met at the conference",
	referrerName: "Ada Lovelace",
	comment: "say hello",
});

const emailChanged = (id: string, email: string): CustomerEvent => ({
	_tag: "EmailChanged",
	id,
	email,
});

// Version 2 renames the changed email: an event written at version 1 reads
// through the upcaster, and the export follows the current declaration.
const customerV2Source = {
	aggregateType: "Customer",
	events: CustomerEventV2Codec,
	schemaVersion: 2,
	subject: "id",
	protect: encrypted(),
	upcasters: customerUpcastersV2,
} as const;

// A decoded value that is not JSON: the counter stays a `BigInt` through
// the codec and would die on `JSON.stringify`.
const BigCounted = Schema.TaggedStruct("BigCounted", {
	id: Schema.String,
	count: personal(Schema.BigInt, { category: "identifier", erased: 0n }),
});

const bigSource = {
	aggregateType: "Big",
	events: Schema.toCodecJson(BigCounted),
	schemaVersion: 1,
	subject: "id",
} as const;

const refuseIndexTrigger = [
	"CREATE FUNCTION refuse_subject_index() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'no index writes'; END; $$",
	"CREATE TRIGGER refuse_subject_index BEFORE INSERT ON events_subjects FOR EACH ROW EXECUTE FUNCTION refuse_subject_index()",
];

const customers = defineProjection({
	name: "customers",
	forget: "nothing to do",
	on: [
		on(protectedCustomer, {
			CustomerRegistered: () => Effect.void,
		}),
	],
	export: (subject: string) =>
		Effect.map(
			Effect.flatMap(
				SqlClient,
				(sql) =>
					sql<{ readonly id: string; readonly name: string }>`
					SELECT id, name FROM customers WHERE id = ${subject}
				`,
			),
			(rows) => rows,
		),
});

const mailingList = defineProjection({
	name: "mailing_list",
	forget: "nothing to do",
	on: [
		on(protectedCustomer, {
			EmailChanged: () => Effect.void,
		}),
	],
});

describe.skipIf(!pgAvailable)("the Postgres subject index", () => {
	for (const driver of pgDrivers) {
		it(`exports each customer's own fields on ${driver}`, async () => {
			const pg = await makePgFixture({ driver });

			try {
				await pg.run(installPgEventStore());
				await pg.run(installSchema(makePgEventSubjectsTableSql()));
				await pg.run(installPgSubjectKeys());
				await pg.run(
					installSchema([
						"CREATE TABLE customers (id TEXT PRIMARY KEY, name TEXT NOT NULL)",
						"INSERT INTO customers (id, name) VALUES ('cus-1', 'Ada Lovelace')",
					]),
				);

				const node = await pg.node(
					layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer)),
				);

				const actorMetadata: EventMetadata = { ...metadata, actor: "op-9" };

				const report = await node.run(
					Effect.gen(function* () {
						const repo = yield* makePgRepository({
							...customerSource,
							protect: encrypted(),
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						const tagged = yield* makePgTaggedEventStore({
							...protectedTagged,
						});

						const index = yield* makePgSubjectIndex({
							sources: [protectedCustomer, protectedTagged],
							projections: [customers, mailingList],
						});

						yield* repo.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada Lovelace", "ada@example.org")],
							metadata,
						);
						yield* repo.save(
							"cus-2",
							0,
							[registered("cus-2", "Bob", "bob@example.org")],
							metadata,
						);
						yield* repo.save(
							"cus-2",
							1,
							[referred("cus-2", "cus-1")],
							metadata,
						);
						const appended = yield* tagged.appendIf([
							{ event: referred("t-9", "cus-1"), tags: [] },
						]);

						yield* repo.save(
							"cus-1",
							1,
							[
								{
									_tag: "EmailChanged",
									id: "cus-1",
									email: "ada.new@example.org",
								} satisfies CustomerEvent,
							],
							actorMetadata,
						);

						const keys = yield* SubjectKeys;
						const exported = yield* index.exportSubject("cus-1", {
							actedAs: true,
						});

						const full = yield* index.exportSubject("cus-1", { full: true });

						yield* keys.destroy("cus-1");

						return {
							exported,
							full,
							withoutActedAs: yield* index.subjectEvents("op-9"),
							withActedAs: yield* index.subjectEvents("op-9", {
								actedAs: true,
							}),
							aggregates: yield* index.aggregatesOf("op-9", { actedAs: true }),
							cus1Aggregates: yield* index.aggregatesOf("cus-1"),
							subjects: yield* index.subjectsIn({
								from: 1,
								to: 1_000_000,
								actedAs: true,
							}),
							taggedId: appended[0]?.stored.aggregateId ?? "",
							forgotten: yield* index.exportSubject("cus-1"),
						};
					}),
				);

				expect(report.exported.events.map((event) => event.type)).toEqual([
					"CustomerRegistered",
					"CustomerReferred",
					"CustomerReferred",
					"EmailChanged",
				]);
				expect(report.exported.events[0]?.data).toEqual({
					name: "Ada Lovelace",
					email: "ada@example.org",
					since: "2026-01-02T03:04:05.000Z",
				});
				expect(report.exported.events[1]?.aggregate).toEqual([
					"Customer",
					"cus-2",
				]);
				expect(report.exported.events[1]?.data).toEqual({
					referrerName: "Ada Lovelace",
				});
				expect(report.full.events[1]?.data).toMatchObject({
					note: "met at the conference",
					referrerName: "Ada Lovelace",
				});
				expect(report.exported.readModels).toEqual({
					customers: [{ id: "cus-1", name: "Ada Lovelace" }],
				});
				expect(report.exported.notCovered).toEqual(["mailing_list"]);

				expect(report.withoutActedAs).toEqual([]);
				expect(report.withActedAs).toHaveLength(1);
				expect(report.withActedAs[0]?.type).toBe("EmailChanged");
				expect(report.withActedAs[0]?.paths).toEqual([]);
				expect(report.aggregates).toEqual([["Customer", "cus-1"]]);
				// Two events in cus-1's aggregate, named once.
				expect(report.cus1Aggregates).toEqual([
					["Customer", "cus-1"],
					["Customer", "cus-2"],
					["TaggedCustomer", report.taggedId],
				]);
				expect(report.subjects).toEqual(["cus-1", "cus-2", "op-9", "t-9"]);

				// The log holds no value of the subject anymore. The customers
				// table still names them: read models follow a forget in the
				// task on forgetting as an event, not here.
				const forgotten = JSON.stringify(report.forgotten.events);

				expect(forgotten).not.toContain("Ada Lovelace");
				expect(forgotten).not.toContain("ada@example.org");
				expect(forgotten).not.toContain("ada.new@example.org");

				await pg.closeNodes();
			} finally {
				await pg.teardown();
			}
		});

		it(`rolls the index back with a failed append on ${driver}`, async () => {
			const pg = await makePgFixture({ driver });

			try {
				await pg.run(installPgEventStore());
				await pg.run(installSchema(makePgEventSubjectsTableSql()));
				await pg.run(installPgSubjectKeys());

				const node = await pg.node(
					layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer)),
				);

				await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;
						const repo = yield* makePgRepository({
							...customerSource,
							protect: encrypted(),
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						yield* repo.save(
							"cus-9",
							0,
							[registered("cus-9", "Nobody", "nobody@example.org")],
							metadata,
						);

						const failed = yield* Effect.flip(
							repo.save(
								"cus-9",
								0,
								[registered("cus-9", "Nobody", "nobody@example.org")],
								metadata,
							),
						);

						expect(failed._tag).toBe("ConcurrencyConflict");

						const rows = yield* sql<{ readonly count: string }>`
							SELECT count(*)::text AS count FROM events_subjects WHERE subject = 'cus-9'
						`;

						expect(rows[0]?.count).toBe("1");

						const index = yield* makePgSubjectIndex({
							sources: [protectedCustomer],
						});

						yield* repo.tombstone("cus-9");

						const cleared = yield* sql<{ readonly count: string }>`
							SELECT count(*)::text AS count FROM events_subjects WHERE subject = 'cus-9'
						`;

						expect(cleared[0]?.count).toBe("0");
						expect(yield* index.aggregatesOf("cus-9")).toEqual([]);
					}),
				);

				await pg.closeNodes();
			} finally {
				await pg.teardown();
			}
		});

		it(`fails the whole save when the index insert fails on ${driver}`, async () => {
			const pg = await makePgFixture({ driver });

			try {
				await pg.run(installPgEventStore());
				await pg.run(installSchema(makePgEventSubjectsTableSql()));
				await pg.run(installPgSubjectKeys());
				await pg.run(installSchema(refuseIndexTrigger));

				const node = await pg.node(
					layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer)),
				);

				await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;
						const repo = yield* makePgRepository({
							...customerSource,
							protect: encrypted(),
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						const failed = yield* Effect.flip(
							repo.save(
								"cus-1",
								0,
								[registered("cus-1", "Ada Lovelace", "ada@example.org")],
								metadata,
							),
						);

						expect(failed._tag).toBe("StorageError");

						const events = yield* sql<{ readonly count: string }>`
							SELECT count(*)::text AS count FROM events
						`;

						expect(events[0]?.count).toBe("0");

						const indexed = yield* sql<{ readonly count: string }>`
							SELECT count(*)::text AS count FROM events_subjects
						`;

						expect(indexed[0]?.count).toBe("0");
					}),
				);

				await pg.closeNodes();
			} finally {
				await pg.teardown();
			}
		});

		it(`fails the whole tagged append when the index insert fails on ${driver}`, async () => {
			const pg = await makePgFixture({ driver });

			try {
				await pg.run(installPgEventStore());
				await pg.run(installSchema(makePgEventSubjectsTableSql()));
				await pg.run(installPgSubjectKeys());
				await pg.run(installSchema(refuseIndexTrigger));

				const node = await pg.node(
					layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer)),
				);

				await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;
						const tagged = yield* makePgTaggedEventStore({
							...protectedTagged,
						});

						const failed = yield* Effect.flip(
							tagged.appendIf([{ event: referred("t-9", "cus-1"), tags: [] }]),
						);

						expect(failed._tag).toBe("StorageError");

						const events = yield* sql<{ readonly count: string }>`
							SELECT count(*)::text AS count FROM events
						`;

						expect(events[0]?.count).toBe("0");

						const indexed = yield* sql<{ readonly count: string }>`
							SELECT count(*)::text AS count FROM events_subjects
						`;

						expect(indexed[0]?.count).toBe("0");
					}),
				);

				await pg.closeNodes();
			} finally {
				await pg.teardown();
			}
		});

		it(`reads renamed fields through an upcaster on ${driver}`, async () => {
			const pg = await makePgFixture({ driver });

			try {
				await pg.run(installPgEventStore());
				await pg.run(installSchema(makePgEventSubjectsTableSql()));
				await pg.run(installPgSubjectKeys());

				const node = await pg.node(
					layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer)),
				);

				const report = await node.run(
					Effect.gen(function* () {
						const repo = yield* makePgRepository({
							...customerSource,
							protect: encrypted(),
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						// Written at version 1, read at version 2: the stored
						// index paths name `email`, the current declaration
						// names `contactEmail`.
						const index = yield* makePgSubjectIndex({
							sources: [customerV2Source],
						});

						yield* repo.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada Lovelace", "ada@example.org")],
							metadata,
						);
						yield* repo.save(
							"cus-1",
							1,
							[emailChanged("cus-1", "ada.new@example.org")],
							metadata,
						);

						const events = yield* index.subjectEvents("cus-1");

						return {
							events,
							exported: yield* index.exportSubject("cus-1"),
						};
					}),
				);

				expect(report.events.map((event) => event.type)).toEqual([
					"CustomerRegistered",
					"EmailChanged",
				]);
				expect(report.events[1]?.paths).toEqual(["contactEmail"]);
				expect(report.events[1]?.event).toMatchObject({
					contactEmail: "ada.new@example.org",
				});
				expect(report.exported.events[1]?.data).toEqual({
					contactEmail: "ada.new@example.org",
				});

				await pg.closeNodes();
			} finally {
				await pg.teardown();
			}
		});

		it(`exports a decoded value that is not JSON on ${driver}`, async () => {
			const pg = await makePgFixture({ driver });

			try {
				await pg.run(installPgEventStore());
				await pg.run(installSchema(makePgEventSubjectsTableSql()));
				await pg.run(installPgSubjectKeys());

				const node = await pg.node(
					layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer)),
				);

				const report = await node.run(
					Effect.gen(function* () {
						const repo = yield* makePgRepository({
							...bigSource,
							evolve: (state) => state,
							initial: (id: string) => ({ id }),
						});

						const index = yield* makePgSubjectIndex({
							sources: [bigSource],
						});

						yield* repo.save(
							"big-1",
							0,
							[{ _tag: "BigCounted", id: "big-1", count: 5n }],
							metadata,
						);

						const events = yield* index.subjectEvents("big-1");

						return {
							events,
							exported: yield* index.exportSubject("big-1"),
						};
					}),
				);

				expect(report.events).toHaveLength(1);
				expect(report.events[0]?.paths).toEqual(["count"]);
				expect(report.events[0]?.event).toEqual({
					_tag: "BigCounted",
					id: "big-1",
					count: "5",
				});
				expect(report.exported.events[0]?.data).toEqual({ count: "5" });

				await pg.closeNodes();
			} finally {
				await pg.teardown();
			}
		});

		it(`reads through the event store reader on ${driver}`, async () => {
			const pg = await makePgFixture({ driver });

			try {
				await pg.run(installPgEventStore());
				await pg.run(installSchema(makePgEventSubjectsTableSql()));
				await pg.run(installPgSubjectKeys());

				const node = await pg.node(
					layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer)),
				);

				await node.run(
					Effect.gen(function* () {
						const repo = yield* makePgRepository({
							...customerSource,
							protect: encrypted(),
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						const reader = yield* makePgEventStoreReader();

						yield* repo.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada Lovelace", "ada@example.org")],
							metadata,
						);

						const tip = yield* reader.tip;

						expect(tip.globalSeq).toBeGreaterThan(0);
					}),
				);

				await pg.closeNodes();
			} finally {
				await pg.teardown();
			}
		});
	}
});
