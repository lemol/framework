import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { EventMetadata } from "@lemol/framework/core";
import { Effect, Schema } from "effect";
import {
	AsyncSQLiteRepository,
	makeEventsTableSql,
	makeSqliteTombstonesTableSql,
	makeSnapshotsTableSql,
} from "../../src/eventstore-sqlite";
import { makeBunSqliteAsyncDatabase } from "../../src/eventstore-sqlite/bun-sqlite";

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
	correlationId: "corr-1",
	causationId: "Increment",
	actor: "tester",
};

describe("AsyncSQLiteRepository", () => {
	let raw: Database;

	beforeEach(() => {
		raw = new Database(":memory:");
		raw.exec(makeEventsTableSql());
		raw.exec(makeSqliteTombstonesTableSql());
		raw.exec(makeSnapshotsTableSql("counter_snapshots"));
	});

	afterEach(() => {
		raw.close();
	});

	const makeRepo = (snapshotEvery?: number) => {
		const db = makeBunSqliteAsyncDatabase(raw);

		return new AsyncSQLiteRepository<string, Counter, Counted>(db, {
			tableName: "events",
			aggregateType: "Counter",
			events: CountedCodec,
			schemaVersion: 1,
			evolve: (s, e) => ({ ...s, total: s.total + e.amount }),
			initial: (id) => ({ id, total: 0n }),
			...(snapshotEvery === undefined
				? {}
				: {
						snapshots: {
							tableName: "counter_snapshots",
							codec: CounterSnapshot,
							schemaVersion: 1,
							every: snapshotEvery,
						},
					}),
		});
	};

	it("saves events and loads aggregate state asynchronously", async () => {
		const repo = makeRepo();

		await Effect.runPromise(
			repo.save(
				"c1",
				0,
				[{ _tag: "Counted", id: "c1", amount: 10n }],
				metadata,
			),
		);

		const loaded = await Effect.runPromise(repo.load("c1"));

		expect(loaded.version).toBe(1);
		expect(loaded.state.total).toBe(10n);
	});

	it("writes snapshot during load (read phase) when threshold reached", async () => {
		const repo = makeRepo(2);

		await Effect.runPromise(
			repo.save(
				"c1",
				0,
				[
					{ _tag: "Counted", id: "c1", amount: 10n },
					{ _tag: "Counted", id: "c1", amount: 20n },
				],
				metadata,
			),
		);

		const loaded = await Effect.runPromise(repo.load("c1"));

		expect(loaded.version).toBe(2);
		expect(loaded.state.total).toBe(30n);

		const snapshots = raw
			.query("SELECT version FROM counter_snapshots WHERE aggregate_id = ?")
			.all("c1") as Array<{ version: number }>;

		expect(snapshots).toEqual([{ version: 2 }]);
	});

	it("treats zero affected rows on expected-version insert as ConcurrencyConflict", async () => {
		// Mock a database where batch returns affectedRows: 0 for the insert
		const mockDb = {
			...makeBunSqliteAsyncDatabase(raw),
			batch: async () => [{ affectedRows: 0 }, { affectedRows: 0 }],
		};

		const repoWithMock = new AsyncSQLiteRepository<string, Counter, Counted>(
			mockDb,
			{
				tableName: "events",
				aggregateType: "Counter",
				events: CountedCodec,
				schemaVersion: 1,
				evolve: (s, e) => ({ ...s, total: s.total + e.amount }),
				initial: (id) => ({ id, total: 0n }),
			},
		);

		const result = await Effect.runPromise(
			Effect.result(
				repoWithMock.save(
					"c1",
					2,
					[{ _tag: "Counted", id: "c1", amount: 5n }],
					metadata,
				),
			),
		);

		expect(result._tag).toBe("Failure");

		if (result._tag === "Failure") {
			expect(result.failure._tag).toBe("ConcurrencyConflict");

			if (result.failure._tag === "ConcurrencyConflict") {
				expect(result.failure.aggregateId).toBe("c1");
				expect(result.failure.expectedVersion).toBe(2);
			}
		}
	});
});
