import { afterAll, describe, expect, it } from "bun:test";
import { makeDurableObjectEventStoreSchemaSql } from "@lemol/framework/eventstore-do";
import { runEventStoreContractSuite } from "@lemol/framework/eventstore-sqlite/contract";
import {
	closeDurableObject,
	durableObjectDispatcher,
	makeDurableObjectSingleCall,
	openDurableObject,
} from "../support/durable-object";

afterAll(() => closeDurableObject());

runEventStoreContractSuite("Cloudflare Durable Object", async () => ({
	db: (await openDurableObject()).asyncDb,
}));

describe("the event store on Cloudflare Durable Object", () => {
	it("lists the schema as DDL entries a migration or constructor can run", () => {
		const statements = makeDurableObjectEventStoreSchemaSql({
			snapshotTables: ["counter_snapshots"],
			statements: ["CREATE TABLE IF NOT EXISTS extra (id TEXT)"],
		});

		expect(statements).toHaveLength(8);
		expect(statements.join("\n")).toContain("events_tombstones");
		expect(statements.join("\n")).toContain("events_live_seq_idx");
		expect(statements.every((sql) => sql.includes("IF NOT EXISTS"))).toBe(true);
		expect(statements.join("\n")).toContain("CREATE INDEX IF NOT EXISTS");
	});

	it("handles integers, booleans, missing rows, and refuses integers DO SQLite would round", async () => {
		const handle = await openDurableObject();
		const result = await handle.call<{
			readonly row: unknown;
			readonly minRow: unknown;
			readonly all: ReadonlyArray<unknown>;
			readonly missing: unknown;
			readonly refusedHighName: string;
			readonly refusedLowName: string;
			readonly refusedHighNumberName: string;
			readonly refusedLowNumberName: string;
			readonly refusedReadPosSyncGet: string;
			readonly refusedReadNegSyncAll: string;
			readonly refusedReadPosAsyncGet: string;
			readonly refusedReadNegAsyncAll: string;
			readonly exactText: unknown;
			readonly exactTextAsync: unknown;
		}>("/check/integers");

		expect(result.row).toEqual({
			id: 1,
			name: "fits",
			n: Number.MAX_SAFE_INTEGER,
			flag: 1,
			ratio: 1.5,
		});
		expect(result.minRow).toEqual({
			id: 2,
			name: "min",
			n: Number.MIN_SAFE_INTEGER,
			flag: 0,
			ratio: -0.25,
		});
		expect(result.all).toEqual([
			{ n: Number.MAX_SAFE_INTEGER },
			{ n: Number.MIN_SAFE_INTEGER },
		]);
		expect(result.missing).toBeNull();
		expect(result.refusedHighName).toBe("RangeError");
		expect(result.refusedLowName).toBe("RangeError");
		expect(result.refusedHighNumberName).toBe("RangeError");
		expect(result.refusedLowNumberName).toBe("RangeError");
		expect(result.refusedReadPosSyncGet).toBe("RangeError");
		expect(result.refusedReadNegSyncAll).toBe("RangeError");
		expect(result.refusedReadPosAsyncGet).toBe("RangeError");
		expect(result.refusedReadNegAsyncAll).toBe("RangeError");
		expect(result.exactText).toEqual({
			pos: "9007199254740993",
			neg: "-9007199254740993",
		});
		expect(result.exactTextAsync).toEqual({
			pos: "9007199254740993",
			neg: "-9007199254740993",
		});
	});

	// framework:49: workerd closed the keep-alive connection of a check that
	// never read its request body, and the next call failed with ECONNRESET
	// about once in twelve. With no retry, two hundred calls in a row hold.
	it("keeps the connection across checks that do not use the request body", async () => {
		const dispatch = await durableObjectDispatcher();

		for (let i = 0; i < 200; i++) {
			const call = makeDurableObjectSingleCall(dispatch, `keep-alive-${i}`);

			await call("/check/integers", { unused: i });
		}
	});

	it("runs immediate transactions and refuses nesting them across wrappers on the same storage", async () => {
		const handle = await openDurableObject();
		const result = await handle.call<{
			readonly outsideFlags: ReadonlyArray<boolean>;
			readonly insideFlags: ReadonlyArray<boolean>;
			readonly afterFlags: ReadonlyArray<boolean>;
			readonly committedOk: boolean;
			readonly rolledBackFailed: boolean;
			readonly outerOk: boolean;
			readonly nestedMessage: string;
			readonly crossWrapperMessage: string;
			readonly crossWrapperRan: boolean;
			readonly nestedImmediateMessage: string;
			readonly rows: ReadonlyArray<unknown>;
		}>("/check/immediate-transaction");

		expect(result.outsideFlags).toEqual([false, false]);
		expect(result.insideFlags).toEqual([true, true]);
		expect(result.afterFlags).toEqual([false, false]);
		expect(result.committedOk).toBe(true);
		expect(result.rolledBackFailed).toBe(true);
		expect(result.outerOk).toBe(true);
		expect(result.nestedMessage).toContain("cannot begin inside another");
		expect(result.crossWrapperMessage).toContain("cannot begin inside another");
		expect(result.crossWrapperRan).toBe(false);
		expect(result.nestedImmediateMessage).toContain(
			"cannot begin inside another",
		);
		expect(result.rows).toEqual([{ name: "imm" }]);
	});

	it("reads only the first row in get without materializing the rest", async () => {
		const handle = await openDurableObject();
		const result = await handle.call<{
			readonly syncRecursive: unknown;
			readonly asyncRecursive: unknown;
			readonly syncOverflowLater: unknown;
			readonly asyncOverflowLater: unknown;
			readonly syncOverflowFirstIsError: boolean;
			readonly asyncOverflowFirstIsError: boolean;
		}>("/check/get-cursor");

		expect(result.syncRecursive).toEqual({ x: 1 });
		expect(result.asyncRecursive).toEqual({ x: 1 });
		expect(result.syncOverflowLater).toEqual({ n: 1, a: 1 });
		expect(result.asyncOverflowLater).toEqual({ n: 1, a: 1 });
		expect(result.syncOverflowFirstIsError).toBe(true);
		expect(result.asyncOverflowFirstIsError).toBe(true);
	});

	it("reports per-statement affectedRows in a mixed batch without leaking prior counts", async () => {
		const handle = await openDurableObject();
		const result = await handle.call<{
			readonly counts: ReadonlyArray<number>;
		}>("/check/batch-counts");

		expect(result.counts).toEqual([1, 0, 0, 0, 1, 1]);
	});

	it("drains multi-row RETURNING write cursors in get, run, and batch so later transactions succeed", async () => {
		const handle = await openDurableObject();
		const result = await handle.call<{
			readonly syncGetRow: unknown;
			readonly afterSyncGet: ReadonlyArray<unknown>;
			readonly asyncGetRow: unknown;
			readonly afterAsyncGet: ReadonlyArray<unknown>;
			readonly afterRun: ReadonlyArray<unknown>;
			readonly batchReturningCounts: ReadonlyArray<number>;
			readonly afterBatch: ReadonlyArray<unknown>;
			readonly followUpCounts: ReadonlyArray<number>;
			readonly deleteGetRow: unknown;
			readonly remainingScratch: ReadonlyArray<unknown>;
			readonly logSteps: ReadonlyArray<string>;
		}>("/check/returning-cursor");

		expect(result.syncGetRow).toEqual({ id: 1, label: "a-sg" });
		expect(result.afterSyncGet).toEqual([
			{ id: 1, label: "a-sg" },
			{ id: 2, label: "b-sg" },
			{ id: 3, label: "c-sg" },
		]);
		expect(result.asyncGetRow).toEqual({ id: 1, label: "a-sg-ag" });
		expect(result.afterAsyncGet).toEqual([
			{ id: 1, label: "a-sg-ag" },
			{ id: 2, label: "b-sg-ag" },
			{ id: 3, label: "c-sg-ag" },
		]);
		expect(result.afterRun).toEqual([
			{ id: 1, label: "a-sg-ag-run" },
			{ id: 2, label: "b-sg-ag-run" },
			{ id: 3, label: "c-sg-ag-run" },
		]);
		expect(result.batchReturningCounts).toEqual([3, 1]);
		expect(result.afterBatch).toEqual([
			{ id: 1, label: "a-sg-ag-run-batch" },
			{ id: 2, label: "b-sg-ag-run-batch" },
			{ id: 3, label: "c-sg-ag-run-batch" },
		]);
		expect(result.followUpCounts).toEqual([1, 1, 1, 1]);
		expect(result.deleteGetRow).toEqual({ id: 1 });
		expect(result.remainingScratch).toEqual([]);
		expect(result.logSteps).toEqual([
			"tx-after-sync-get",
			"batch-after-sync-get",
			"tx-after-async-get",
			"batch-after-async-get",
			"tx-after-run",
			"batch-after-run",
			"in-batch",
			"tx-after-batch",
			"batch-after-batch",
			"tx-after-delete-get",
		]);
	});

	it("runs the synchronous command bus, an inline projector that reads before writing, and tagged appends", async () => {
		const handle = await openDurableObject();
		const result = await handle.call<{
			readonly refused: string;
			readonly summary: ReadonlyArray<unknown>;
			readonly taggedFirstLen: number;
			readonly taggedConflict: string;
		}>("/check/bus-and-projector");

		expect(result.refused).toBe("Refused");
		expect(result.summary).toEqual([
			{ id: "c1", total: 90, peak: 50 },
			{ id: "c2", total: 7, peak: 7 },
		]);
		expect(result.taggedFirstLen).toBe(1);
		expect(result.taggedConflict).toBe("AppendConditionFailed");
	});
});
