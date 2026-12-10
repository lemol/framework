import { describe, expect, it } from "bun:test";
import {
	type EventMetadata,
	defineProjection,
	on,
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
import { Effect, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type CustomerEvent,
	customerSource,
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

const customers = defineProjection({
	name: "customers",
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
						yield* tagged.appendIf([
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
							subjects: yield* index.subjectsIn({
								from: 1,
								to: 1_000_000,
								actedAs: true,
							}),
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
