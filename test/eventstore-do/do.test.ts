import { afterAll, describe, expect, it } from "bun:test";
import { makeDurableObjectEventStoreSchemaSql } from "@lemol/framework/eventstore-do";
import { runEventStoreContractSuite } from "@lemol/framework/eventstore-sqlite/contract";
import {
	closeDurableObject,
	openDurableObject,
} from "../support/durable-object";

afterAll(() => closeDurableObject());

runEventStoreContractSuite("Cloudflare Durable Object", async () => ({
	db: (await openDurableObject()).asyncDb,
}));

describe("the event store on Cloudflare Durable Object", () => {
	it("lists the schema as statements a migration or constructor can run", () => {
		const statements = makeDurableObjectEventStoreSchemaSql({
			snapshotTables: ["counter_snapshots"],
			statements: ["CREATE TABLE IF NOT EXISTS extra (id TEXT)"],
		});

		expect(statements).toHaveLength(6);
		expect(statements.every((sql) => sql.includes("IF NOT EXISTS"))).toBe(true);
	});

	it("handles integers, booleans, missing rows, and refuses integers DO SQLite would round", async () => {
		const handle = await openDurableObject();
		const result = await handle.call<{
			readonly row: unknown;
			readonly all: ReadonlyArray<unknown>;
			readonly missing: unknown;
			readonly refusedHighName: string;
			readonly refusedLowName: string;
			readonly exactText: unknown;
		}>("/check/integers");

		expect(result.row).toEqual({
			id: 1,
			name: "fits",
			n: Number.MAX_SAFE_INTEGER,
			flag: 1,
		});
		expect(result.all).toEqual([{ n: Number.MAX_SAFE_INTEGER }]);
		expect(result.missing).toBeNull();
		expect(result.refusedHighName).toBe("RangeError");
		expect(result.refusedLowName).toBe("RangeError");
		expect(result.exactText).toEqual({ n: "9007199254740993" });
	});

	it("runs immediate transactions and refuses nesting them", async () => {
		const handle = await openDurableObject();
		const result = await handle.call<{
			readonly committedOk: boolean;
			readonly rolledBackFailed: boolean;
			readonly outerOk: boolean;
			readonly nestedMessage: string;
			readonly rows: ReadonlyArray<unknown>;
		}>("/check/immediate-transaction");

		expect(result.committedOk).toBe(true);
		expect(result.rolledBackFailed).toBe(true);
		expect(result.outerOk).toBe(true);
		expect(result.nestedMessage).toContain("cannot begin inside another");
		expect(result.rows).toEqual([{ name: "imm" }]);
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
