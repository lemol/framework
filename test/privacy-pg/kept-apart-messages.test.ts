import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { keptApart, messageOwner } from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgKeptValues,
	installPgSubjectKeys,
	layerPgKeptValues,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import { installPgSubscriptions } from "@lemol/framework/utils-pg";
import { Effect, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	CustomerState,
	customerSource,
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

const customerConfig = {
	...customerSource,
	protect: keptApart(),
	snapshots: { codec: CustomerState, schemaVersion: 1, every: 2 },
} as const;

const makeCustomerRepository = makePgRepository({
	...customerConfig,
	evolve: evolveCustomer,
	initial: initialCustomer,
});

const forgetOptions = { reason: "erasure request", actor: "dpo" };

const fields = (name: string) =>
	JSON.stringify({
		'["name"]': { value: name, category: "name", path: "name", label: "name" },
	});

// What the queues slice writes: one row per message and subject, owned by
// the message, with the queue and the id beside it.
const insertMessageRow = (queue: string, id: string, subject: string) =>
	Effect.gen(function* () {
		const sql = yield* SqlClient;

		yield* sql`
			INSERT INTO personal_values (owner, subject, aggregate_type, aggregate_id, fields)
			VALUES (${messageOwner(queue, id)}, ${subject}, ${queue}, ${id}, ${fields("Ada")}::text::jsonb)
		`;
	});

const valueRows = Effect.gen(function* () {
	const sql = yield* SqlClient;

	return yield* sql<{
		readonly owner: string;
		readonly subject: string;
		readonly fields: string;
	}>`
		SELECT owner, subject, fields::text AS fields FROM personal_values
		ORDER BY owner, subject
	`;
});

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"a message's kept values on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgKeptValues());
			await pg.run(installPgErasure({ sources: [customerConfig] }));
			await pg.run(installPgSubscriptions());
		});

		afterEach(() => pg.teardown());

		it("forget deletes a subject's message rows when no event source keeps values apart", async () => {
			const node = await pg.node(Layer.empty);

			const out = await node.run(
				Effect.gen(function* () {
					yield* insertMessageRow("welcomes", "w-1", "cus-1");
					yield* insertMessageRow("orders:eu", "o:1", "cus-1");
					yield* insertMessageRow("welcomes", "w-2", "cus-2");

					const erasure = yield* makePgErasure({ sources: [], queues: {} });

					const before = yield* erasure.verifyForgotten("cus-1");

					yield* erasure.forget("cus-1", forgetOptions);

					const verified = yield* erasure.verifyForgotten("cus-1");

					return { before, verified, rows: yield* valueRows };
				}),
			);

			await node.dispose();

			expect(out.before.remaining).toEqual([
				{
					kind: "message",
					queue: "orders:eu",
					id: "o:1",
					state: "kept",
					reason: "readable",
				},
				{
					kind: "message",
					queue: "welcomes",
					id: "w-1",
					state: "kept",
					reason: "readable",
				},
			]);
			expect(out.verified.remaining).toEqual([]);
			expect(out.rows.map((row) => [row.owner, row.subject])).toEqual([
				[messageOwner("welcomes", "w-2"), "cus-2"],
			]);
		});

		it("forget runs without a values table when only queues are configured", async () => {
			const node = await pg.node(Layer.empty);

			const out = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`DROP TABLE personal_values`;

					const erasure = yield* makePgErasure({ sources: [], queues: {} });

					const forgotten = yield* erasure.forget("cus-1", forgetOptions);
					const verified = yield* erasure.verifyForgotten("cus-1");

					return { forgotten, verified };
				}),
			);

			await node.dispose();

			expect(out.forgotten.appended).toBe(true);
			expect(out.verified.remaining).toEqual([]);
		});

		it("rechecks a table installed in a rolled-back transaction", async () => {
			const node = await pg.node(Layer.empty);

			const out = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`DROP TABLE personal_values`;

					const erasure = yield* makePgErasure({ sources: [], queues: {} });

					yield* erasure.verifyForgotten("cus-1");
					yield* sql
						.withTransaction(
							Effect.gen(function* () {
								yield* installPgKeptValues();
								yield* erasure.verifyForgotten("cus-1");

								return yield* Effect.fail("rollback");
							}),
						)
						.pipe(
							Effect.catch((error) =>
								error === "rollback" ? Effect.void : Effect.fail(error),
							),
						);

					return yield* erasure.verifyForgotten("cus-1");
				}),
			);

			await node.dispose();

			expect(out.remaining).toEqual([]);
		});

		it("rechecks a dropped table before forgetting on the same instance", async () => {
			const node = await pg.node(Layer.empty);

			const out = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const erasure = yield* makePgErasure({ sources: [], queues: {} });

					yield* erasure.verifyForgotten("cus-1");
					yield* sql`DROP TABLE personal_values`;

					return yield* erasure.forget("cus-1", forgetOptions);
				}),
			);

			await node.dispose();

			expect(out.appended).toBe(true);
		});

		it("forgets rows installed while waiting for the lifecycle lock", async () => {
			await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`DROP TABLE personal_values`;
				}),
			);
			const node = await pg.node(Layer.empty);
			let release!: () => void;
			let ready!: (pid: number) => void;
			const released = new Promise<void>((resolve) => {
				release = resolve;
			});

			const locked = new Promise<number>((resolve) => {
				ready = resolve;
			});

			const blocker = pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql.withTransaction(
						Effect.gen(function* () {
							yield* sql`SELECT pg_advisory_xact_lock(hashtext(${"$subject/cus-1"}))`;
							const [row] = yield* sql<{
								pid: number;
							}>`SELECT pg_backend_pid() AS pid`;

							yield* Effect.sync(() => ready(row!.pid));
							yield* Effect.promise(() => released);
							yield* installPgKeptValues();
							yield* insertMessageRow("orders", "o:1", "cus-1");
						}),
					);
				}),
			);

			const pid = await locked;
			const forgetting = node.run(
				Effect.gen(function* () {
					const erasure = yield* makePgErasure({ sources: [], queues: {} });

					return yield* erasure.forget("cus-1", forgetOptions);
				}),
			);

			try {
				let blocked = false;

				for (let i = 0; i < 200 && !blocked; i++) {
					blocked = await pg.run(
						Effect.gen(function* () {
							const sql = yield* SqlClient;
							const [row] = yield* sql<{
								blocked: boolean;
							}>`SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE ${pid} = ANY(pg_blocking_pids(pid))) AS blocked`;

							return row!.blocked;
						}),
					);

					if (!blocked) await Bun.sleep(10);
				}

				expect(blocked).toBe(true);
			} finally {
				release();
			}

			await blocker;
			const forgotten = await forgetting;
			const rows = await pg.run(valueRows);

			expect(forgotten.appended).toBe(true);
			expect(rows).toEqual([]);
		});

		it("correct skips a message owner with key handling enabled", async () => {
			await pg.run(installPgSubjectKeys());
			const node = await pg.node(
				Layer.mergeAll(
					layerPgKeptValues(),
					layerPgSubjectKeys({ notifications: false }).pipe(
						Layer.provideMerge(wrapLayer),
					),
				),
			);

			const out = await node.run(
				Effect.gen(function* () {
					yield* insertMessageRow("orders:eu", "o:1", "cus-1");
					const erasure = yield* makePgErasure({
						sources: [customerConfig],
						queues: { encrypted: true },
					});

					const corrected = yield* erasure.correct("cus-1", {
						eventId: messageOwner("orders:eu", "o:1"),
						path: "name",
						value: "changed",
						reason: "request",
						actor: "dpo",
					});

					return { corrected, rows: yield* valueRows };
				}),
			);

			expect(out.corrected.rowsUpdated).toBe(0);
			expect(JSON.parse(out.rows[0]!.fields)).toEqual(
				JSON.parse(fields("Ada")),
			);
		});

		it("verifies kept values with column-level read grants", async () => {
			const node = await pg.node(layerPgKeptValues());
			const out = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const role = sql(`reader_${pg.schema}`);

					yield* insertMessageRow("orders", "o-1", "cus-1");
					const erasure = yield* makePgErasure({ sources: [customerConfig] });
					let remaining: unknown;

					yield* sql
						.withTransaction(
							Effect.gen(function* () {
								yield* sql`CREATE ROLE ${role}`;
								yield* sql`GRANT USAGE ON SCHEMA ${sql(pg.schema)} TO ${role}`;
								yield* sql`GRANT SELECT ON ALL TABLES IN SCHEMA ${sql(pg.schema)} TO ${role}`;
								yield* sql`REVOKE SELECT ON personal_values FROM ${role}`;
								yield* sql`GRANT SELECT (owner, subject, aggregate_type, aggregate_id) ON personal_values TO ${role}`;
								yield* sql`SET LOCAL ROLE ${role}`;
								remaining = (yield* erasure.verifyForgotten("cus-1")).remaining;

								return yield* Effect.fail("rollback");
							}),
						)
						.pipe(
							Effect.catch((error) =>
								error === "rollback" ? Effect.void : Effect.fail(error),
							),
						);

					return remaining;
				}),
			);

			await node.dispose();
			expect(out).toEqual([
				{
					kind: "message",
					queue: "orders",
					id: "o-1",
					state: "kept",
					reason: "readable",
				},
			]);
		});

		it("still requires the values table for a kept-apart source", async () => {
			const node = await pg.node(layerPgKeptValues());

			const out = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const erasure = yield* makePgErasure({ sources: [customerConfig] });

					yield* erasure.verifyForgotten("cus-1");
					yield* sql`DROP TABLE personal_values`;

					const verify = yield* Effect.flip(erasure.verifyForgotten("cus-1"));
					const forget = yield* Effect.flip(
						erasure.forget("cus-1", forgetOptions),
					);

					return { verify, forget };
				}),
			);

			await node.dispose();

			expect(out.verify.message).toContain(
				"is missing: create it with installPgKeptValues()",
			);
			expect(out.forget.message).toContain(
				"is missing: create it with installPgKeptValues()",
			);
		});

		it("verifyForgotten reports a message row left for a forgotten subject as a message, beside kept-apart events", async () => {
			const node = await pg.node(layerPgKeptValues());

			const out = await node.run(
				Effect.gen(function* () {
					const customers = yield* makeCustomerRepository;

					yield* customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Alice", "alice@example.com")],
						metadata,
					);

					const erasure = yield* makePgErasure({
						sources: [customerConfig],
					});

					yield* erasure.forget("cus-1", forgetOptions);

					const empty = yield* erasure.verifyForgotten("cus-1");

					// Put one back by hand, as a message's.
					yield* insertMessageRow("welcomes", "w-1", "cus-1");

					const putBack = yield* erasure.verifyForgotten("cus-1");

					return { empty: empty.remaining, putBack: putBack.remaining };
				}),
			);

			await node.dispose();

			expect(out.empty).toEqual([]);
			expect(out.putBack).toEqual([
				{
					kind: "message",
					queue: "welcomes",
					id: "w-1",
					state: "kept",
					reason: "readable",
				},
			]);
		});

		it("correct leaves a message's rows untouched", async () => {
			const node = await pg.node(layerPgKeptValues());

			const out = await node.run(
				Effect.gen(function* () {
					const customers = yield* makeCustomerRepository;

					yield* customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Alice", "alice@example.com")],
						metadata,
					);
					yield* insertMessageRow("welcomes", "w-1", "cus-1");

					const erasure = yield* makePgErasure({
						sources: [customerConfig],
						queues: {},
					});

					const byCategory = yield* erasure.correct("cus-1", {
						category: "name",
						value: "Ada King",
						reason: "legal name change",
						actor: "dpo",
					});

					const byOwner = yield* erasure.correct("cus-1", {
						eventId: messageOwner("welcomes", "w-1"),
						path: "name",
						value: "Ada King",
						reason: "legal name change",
						actor: "dpo",
					});

					const rows = yield* valueRows;

					return {
						byCategory,
						byOwner,
						message: rows.find(
							(row) => row.owner === messageOwner("welcomes", "w-1"),
						),
						events: rows.filter((row) => !row.owner.startsWith("message:")),
					};
				}),
			);

			await node.dispose();

			expect(out.byCategory.rowsUpdated).toBe(1);
			expect(out.byCategory.fieldsUpdated).toBe(1);
			expect(out.byOwner.rowsUpdated).toBe(0);
			expect(JSON.parse(out.message!.fields)).toEqual(
				JSON.parse(fields("Ada")),
			);
			expect(out.events.map((row) => row.fields).join()).toContain("Ada King");
		});
	},
);
