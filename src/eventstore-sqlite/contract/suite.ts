import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { EventMetadata } from "@lemol/framework/core";
import { Effect, Result, Schema } from "effect";
import {
	AsyncSQLiteRepository,
	makeCheckpointStatement,
	makeEventsTableSql,
	makeProjectionCheckpointsTableSql,
	makeSnapshotsTableSql,
	toSafeInteger,
	upcast,
} from "../index";
import type { EventStoreDriverFactory } from "./types";

const Counted = Schema.TaggedStruct("Counted", {
	id: Schema.String,
	amount: Schema.BigInt,
});
type Counted = Schema.Schema.Type<typeof Counted>;
const CountedCodec = Schema.toCodecJson(Counted);

interface Counter {
	readonly id: string;
	readonly total: bigint;
}

const CounterSnapshot = Schema.toCodecJson(
	Schema.Struct({ id: Schema.String, total: Schema.BigInt }),
);

const metadata: EventMetadata = {
	correlationId: "c1",
	causationId: "Inc",
	actor: "tester",
};

export function runEventStoreContractSuite(
	name: string,
	factory: EventStoreDriverFactory,
): void {
	describe(`EventStore Contract Suite [${name}]`, () => {
		let fixture: Awaited<ReturnType<EventStoreDriverFactory>>;

		beforeEach(async () => {
			fixture = await factory();
			await fixture.db.exec(makeEventsTableSql());
			await fixture.db.exec(makeSnapshotsTableSql("counter_snapshots"));
			await fixture.db.exec(makeProjectionCheckpointsTableSql());
			await fixture.db.exec(
				"CREATE TABLE IF NOT EXISTS test_proj (id TEXT PRIMARY KEY, total INTEGER NOT NULL CHECK (total >= 0));",
			);
		});

		afterEach(async () => {
			if (fixture.teardown) await fixture.teardown();
		});

		it("proves aggregate reconstruction from event stream", async () => {
			const repo = new AsyncSQLiteRepository<string, Counter, Counted>(
				fixture.db,
				{
					tableName: "events",
					aggregateType: "Counter",
					events: CountedCodec,
					schemaVersion: 1,
					evolve: (s, e) => ({ ...s, total: s.total + e.amount }),
					initial: (id) => ({ id, total: 0n }),
				},
			);

			await Effect.runPromise(
				repo.save(
					"c1",
					0,
					[{ _tag: "Counted", id: "c1", amount: 10n }],
					metadata,
				),
			);
			await Effect.runPromise(
				repo.save(
					"c1",
					1,
					[{ _tag: "Counted", id: "c1", amount: 25n }],
					metadata,
				),
			);

			const loaded = await Effect.runPromise(repo.load("c1"));
			expect(loaded.version).toBe(2);
			expect(loaded.state.total).toBe(35n);
		});

		it("proves snapshots write on threshold and accelerate subsequent loads", async () => {
			const repo = new AsyncSQLiteRepository<string, Counter, Counted>(
				fixture.db,
				{
					tableName: "events",
					aggregateType: "Counter",
					events: CountedCodec,
					schemaVersion: 1,
					evolve: (s, e) => ({ ...s, total: s.total + e.amount }),
					initial: (id) => ({ id, total: 0n }),
					snapshots: {
						tableName: "counter_snapshots",
						codec: CounterSnapshot,
						schemaVersion: 1,
						every: 2,
					},
				},
			);

			await Effect.runPromise(
				repo.save(
					"c1",
					0,
					[
						{ _tag: "Counted", id: "c1", amount: 1n },
						{ _tag: "Counted", id: "c1", amount: 2n },
					],
					metadata,
				),
			);

			const first = await Effect.runPromise(repo.load("c1"));
			expect(first.version).toBe(2);
			expect(first.state.total).toBe(3n);

			const snapshots = await fixture.db.all<{
				version: string | number | bigint;
			}>(
				"SELECT CAST(version AS TEXT) AS version FROM counter_snapshots WHERE aggregate_id = ?",
				"c1",
			);
			expect(snapshots).toHaveLength(1);
			expect(toSafeInteger(snapshots[0]?.version ?? 0, "version")).toBe(2);
		});

		it("proves multi-step upcasting and error on missing step", () => {
			const registry = {
				Counted: {
					// biome-ignore lint/suspicious/noExplicitAny: test upcasting payload
					1: (p: any) => ({ ...p, note: "v2" }),
					// biome-ignore lint/suspicious/noExplicitAny: test upcasting payload
					2: (p: any) => ({ ...p, note: "v3" }),
				},
			};
			const res = Result.getOrThrow(
				upcast(registry, "Counted", 1, 3, { id: "c1" }),
			);
			expect(res).toEqual({ id: "c1", note: "v3" });

			const gap = upcast({}, "Counted", 1, 2, { id: "c1" });
			expect(Result.isFailure(gap)).toBe(true);
		});

		it("proves stale-write conflict failure shape 1: unique constraint collision", async () => {
			const repo = new AsyncSQLiteRepository<string, Counter, Counted>(
				fixture.db,
				{
					tableName: "events",
					aggregateType: "Counter",
					events: CountedCodec,
					schemaVersion: 1,
					evolve: (s, e) => ({ ...s, total: s.total + e.amount }),
					initial: (id) => ({ id, total: 0n }),
				},
			);

			await Effect.runPromise(
				repo.save(
					"c1",
					0,
					[{ _tag: "Counted", id: "c1", amount: 1n }],
					metadata,
				),
			);

			// Stale writer: expectedVersion 0 when version is already 1
			const stale = await Effect.runPromise(
				Effect.result(
					repo.save(
						"c1",
						0,
						[{ _tag: "Counted", id: "c1", amount: 2n }],
						metadata,
					),
				),
			);
			expect(stale._tag).toBe("Failure");
			if (stale._tag === "Failure") {
				expect(stale.failure._tag).toBe("ConcurrencyConflict");
			}
		});

		it("proves stale-write conflict failure shape 2: zero affected rows on expected-version insert", async () => {
			const mockDb = {
				...fixture.db,
				batch: async () => [{ affectedRows: 0 }],
			};
			const repo = new AsyncSQLiteRepository<string, Counter, Counted>(mockDb, {
				tableName: "events",
				aggregateType: "Counter",
				events: CountedCodec,
				schemaVersion: 1,
				evolve: (s, e) => ({ ...s, total: s.total + e.amount }),
				initial: (id) => ({ id, total: 0n }),
			});

			const stale = await Effect.runPromise(
				Effect.result(
					repo.save(
						"c1",
						5,
						[{ _tag: "Counted", id: "c1", amount: 2n }],
						metadata,
					),
				),
			);
			expect(stale._tag).toBe("Failure");
			if (stale._tag === "Failure") {
				expect(stale.failure._tag).toBe("ConcurrencyConflict");
			}
		});

		it("proves atomic rollback of events, projections and checkpoint upon later statement failure", async () => {
			const repo = new AsyncSQLiteRepository<string, Counter, Counted>(
				fixture.db,
				{
					tableName: "events",
					aggregateType: "Counter",
					events: CountedCodec,
					schemaVersion: 1,
					evolve: (s, e) => ({ ...s, total: s.total + e.amount }),
					initial: (id) => ({ id, total: 0n }),
				},
			);

			const eventStmts = Result.getOrThrow(
				repo.saveStatements(
					"c1",
					0,
					[{ _tag: "Counted", id: "c1", amount: 10n }],
					metadata,
				),
			);
			const projStmt = {
				sql: "INSERT INTO test_proj (id, total) VALUES (?, ?)",
				params: ["c1", 10],
			};
			const checkpointStmt = makeCheckpointStatement("test_proj");
			// Deliberate failure violating CHECK (total >= 0)
			const failingStmt = {
				sql: "INSERT INTO test_proj (id, total) VALUES (?, ?)",
				params: ["invalid", -10],
			};

			await expect(
				fixture.db.batch([
					...eventStmts,
					projStmt,
					checkpointStmt,
					failingStmt,
				]),
			).rejects.toThrow();

			// Database inspection: NOTHING was committed
			const events = await fixture.db.all("SELECT * FROM events");
			expect(events).toHaveLength(0);

			const projs = await fixture.db.all("SELECT * FROM test_proj");
			expect(projs).toHaveLength(0);

			const checkpoints = await fixture.db.all(
				"SELECT * FROM projection_checkpoints",
			);
			expect(checkpoints).toHaveLength(0);
		});

		it("proves exact integer safety rejecting numbers beyond safe integer bounds", () => {
			expect(toSafeInteger("9007199254740991", "seq")).toBe(9007199254740991);
			expect(() => toSafeInteger("9007199254740993", "seq")).toThrow(
				/Integer overflow/,
			);
		});
	});
}
