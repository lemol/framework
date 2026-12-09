import { afterAll, describe, expect, it } from "bun:test";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { Effect, Result, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { personal } from "../../src/core";
import {
	AsyncSQLiteRepository,
	SQLiteRepository,
	makeEventsTableSql,
	makeSqliteTombstonesTableSql,
} from "../../src/eventstore-sqlite";
import { makePgFixture, pgAvailable } from "../support/pg";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";

const PlainRegistered = Schema.TaggedStruct("CustomerRegistered", {
	id: Schema.String,
	name: Schema.String,
	email: Schema.String,
});

const DeclaredRegistered = Schema.TaggedStruct("CustomerRegistered", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
	email: personal(Schema.String, {
		category: "contact",
		erased: "erased@invalid.example",
	}),
});

const PlainEvent = Schema.Union([PlainRegistered]);
type PlainEvent = Schema.Schema.Type<typeof PlainEvent>;

const DeclaredEvent = Schema.Union([DeclaredRegistered]);
type DeclaredEvent = Schema.Schema.Type<typeof DeclaredRegistered>;

const PlainCodec: Schema.Codec<PlainEvent, Schema.Json> =
	Schema.toCodecJson(PlainEvent);

const DeclaredCodec: Schema.Codec<DeclaredEvent, Schema.Json> =
	Schema.toCodecJson(DeclaredEvent);

interface Customer {
	readonly id: string;
	readonly name: string;
	readonly email: string;
}

const initial = (id: string): Customer => ({ id, name: "", email: "" });

const evolve = (
	state: Customer,
	event: PlainEvent | DeclaredEvent,
): Customer => ({
	...state,
	name: event.name,
	email: event.email,
});

const metadata = {
	correlationId: "corr-1",
	causationId: "Register",
	actor: "tester",
} as const;

const customer = {
	_tag: "CustomerRegistered",
	id: "cust-1",
	name: "Ada Lovelace",
	email: "ada@example.test",
} as const;

describe("personal declarations preserve stored bytes", () => {
	it("encodes byte for byte what it encoded before", () => {
		const plain = JSON.stringify(Schema.encodeSync(PlainCodec)(customer));
		const declared = JSON.stringify(Schema.encodeSync(DeclaredCodec)(customer));

		expect(declared).toBe(plain);
	});

	for (const [name, open] of sqliteDrivers) {
		it(`stores identical payloads on SQLite (${name})`, () => {
			const handle = open();

			try {
				handle.db.exec(makeEventsTableSql());
				handle.db.exec(makeSqliteTombstonesTableSql());

				const plainRepo = new SQLiteRepository<string, Customer, PlainEvent>(
					handle.db,
					{
						tableName: "events",
						aggregateType: "Customer",
						events: PlainCodec,
						schemaVersion: 1,
						evolve,
						initial,
					},
				);

				const declaredRepo = new SQLiteRepository<
					string,
					Customer,
					DeclaredEvent
				>(handle.db, {
					tableName: "events",
					aggregateType: "Customer",
					events: DeclaredCodec,
					schemaVersion: 1,
					evolve,
					initial,
				});

				Result.getOrThrow(
					plainRepo.save("cust-plain", 0, [customer], metadata),
				);
				Result.getOrThrow(
					declaredRepo.save("cust-declared", 0, [customer], metadata),
				);

				const rows = handle.db.all(
					"SELECT aggregate_id, payload FROM events ORDER BY aggregate_id",
				) as ReadonlyArray<{
					readonly aggregate_id: string;
					readonly payload: string;
				}>;

				expect(rows.map((row) => row.aggregate_id)).toEqual([
					"cust-declared",
					"cust-plain",
				]);
				expect(rows[0]?.payload).toBe(rows[1]?.payload);
				expect(rows[0]?.payload).toBe(
					JSON.stringify(Schema.encodeSync(PlainCodec)(customer)),
				);
			} finally {
				handle.close();
			}
		});
	}
});

afterAll(() => closeD1());

for (const [name, open] of asyncSqliteDrivers) {
	it(`stores identical payloads on ${name} (async)`, async () => {
		const fixture = await open();

		try {
			await fixture.db.exec(makeEventsTableSql());
			await fixture.db.exec(makeSqliteTombstonesTableSql());

			const plainRepo = new AsyncSQLiteRepository<string, Customer, PlainEvent>(
				fixture.db,
				{
					tableName: "events",
					aggregateType: "Customer",
					events: PlainCodec,
					schemaVersion: 1,
					evolve,
					initial,
				},
			);

			const declaredRepo = new AsyncSQLiteRepository<
				string,
				Customer,
				DeclaredEvent
			>(fixture.db, {
				tableName: "events",
				aggregateType: "Customer",
				events: DeclaredCodec,
				schemaVersion: 1,
				evolve,
				initial,
			});

			await Effect.runPromise(
				plainRepo.save("cust-plain", 0, [customer], metadata),
			);
			await Effect.runPromise(
				declaredRepo.save("cust-declared", 0, [customer], metadata),
			);

			const rows = await fixture.db.all<{
				readonly aggregate_id: string;
				readonly payload: string;
			}>("SELECT aggregate_id, payload FROM events ORDER BY aggregate_id");

			expect(rows.map((row) => row.aggregate_id)).toEqual([
				"cust-declared",
				"cust-plain",
			]);
			expect(rows[0]?.payload).toBe(rows[1]?.payload);
		} finally {
			fixture.close();
		}
	}, 60_000);
}

describe.skipIf(!pgAvailable)(
	"personal declarations preserve stored bytes on Postgres",
	() => {
		it("stores identical payloads with and without declarations", async () => {
			const pg = await makePgFixture();

			try {
				await pg.run(installPgEventStore());

				const plainSave = Effect.flatMap(
					makePgRepository<string, Customer, PlainEvent>({
						aggregateType: "Customer",
						events: PlainCodec,
						schemaVersion: 1,
						evolve,
						initial,
					}),
					(repo) => repo.save("cust-plain", 0, [customer], metadata),
				);

				const declaredSave = Effect.flatMap(
					makePgRepository<string, Customer, DeclaredEvent>({
						aggregateType: "Customer",
						events: DeclaredCodec,
						schemaVersion: 1,
						evolve,
						initial,
					}),
					(repo) => repo.save("cust-declared", 0, [customer], metadata),
				);

				await pg.run(
					Effect.gen(function* () {
						yield* plainSave;
						yield* declaredSave;
					}),
				);

				const rows = await pg.run(
					Effect.flatMap(
						Effect.service(SqlClient),
						(sql) =>
							sql<{ readonly aggregate_id: string; readonly payload: string }>`
							SELECT aggregate_id, payload::text AS payload FROM events ORDER BY aggregate_id
						`,
					),
				);

				const payloads = new Map(
					rows.map((row) => [row.aggregate_id, row.payload]),
				);

				expect(payloads.get("cust-plain")).toBeDefined();
				expect(payloads.get("cust-declared")).toBe(payloads.get("cust-plain"));
			} finally {
				await pg.teardown();
			}
		}, 60_000);
	},
);
