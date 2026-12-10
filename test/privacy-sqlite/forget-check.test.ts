import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { SqliteDatabase } from "@lemol/framework/eventstore-sqlite";
import {
	type ForgetScenario,
	eventsProblems,
	remainingProblems,
} from "@lemol/framework/privacy";
import { checkSqliteForgotten } from "@lemol/framework/privacy-sqlite/forget-suite";
import { Effect } from "effect";
import { type SqliteHandle, sqliteDrivers } from "../support/sqlite";

const NAME = "Ada Lovelace of Marylebone";

const [, openSqlite] = sqliteDrivers[0] as (typeof sqliteDrivers)[number];

/**
 * The check on its own, over a database the test writes by hand: a log in
 * `actual_events`, a read model, and steps that are plain statements.
 */
describe("checkForgotten", () => {
	let handle: SqliteHandle;

	beforeEach(() => {
		handle = openSqlite();
		handle.db.exec(
			"CREATE TABLE actual_events (id INTEGER PRIMARY KEY, payload TEXT)",
		);
		handle.db.exec(
			"CREATE TABLE other_events (id INTEGER PRIMARY KEY, payload TEXT)",
		);
		handle.db.exec("CREATE TABLE read_model (id TEXT PRIMARY KEY, name TEXT)");
	});

	afterEach(() => handle.close());

	const exec = (sql: string, ...params: ReadonlyArray<unknown>) =>
		Effect.sync(() => {
			handle.db.run(sql, ...(params as Array<never>));
		});

	const check = (scenario: ForgetScenario<never>) =>
		Effect.runPromise(
			Effect.result(
				Effect.provideService(
					checkSqliteForgotten(scenario),
					SqliteDatabase,
					handle.db,
				),
			),
		);

	const report = async (scenario: ForgetScenario<never>) => {
		const result = await check(scenario);

		if (result._tag === "Failure") throw new Error(JSON.stringify(result));

		return result.success;
	};

	const inTheClear: ForgetScenario<never> = {
		values: [NAME],
		steps: [
			{
				name: "append",
				run: exec("INSERT INTO actual_events (payload) VALUES (?)", NAME),
			},
			{
				name: "project",
				run: exec("INSERT INTO read_model VALUES ('acc-1', ?)", NAME),
			},
		],
		forget: Effect.andThen(
			exec("DELETE FROM actual_events"),
			exec("DELETE FROM read_model"),
		),
	};

	const untouched = () =>
		handle.db.all(
			"SELECT * FROM actual_events UNION ALL SELECT id, name FROM read_model",
		);

	test("an empty list of log tables fails the check before anything runs", async () => {
		const result = await check({ ...inTheClear, eventsTable: [] });

		expect(result._tag).toBe("Failure");
		expect(String(result._tag === "Failure" && result.failure)).toContain(
			"eventsTable",
		);
		expect(untouched()).toEqual([]);
	});

	test("a scenario with no value to look for fails the check before anything runs", async () => {
		for (const values of [[], [""], ["", NAME]]) {
			const result = await check({ ...inTheClear, values });

			expect(result._tag).toBe("Failure");
			expect(String(result._tag === "Failure" && result.failure)).toContain(
				"values",
			);
			expect(untouched()).toEqual([]);
		}
	});

	test("a log table that does not exist fails the check, not reads clean", async () => {
		const result = await check({ ...inTheClear, eventsTable: "events_typo" });

		expect(result._tag).toBe("Failure");
		expect(JSON.stringify(result)).toContain("events_typo");
	});

	test("the log is the table the scenario names", async () => {
		const seen = await report({ ...inTheClear, eventsTable: "actual_events" });

		expect(eventsProblems(seen)).toEqual([
			`"${NAME}" in actual_events.payload at {"id":"1"}, after append`,
			`"${NAME}" in actual_events.payload at {"id":"1"}, after project`,
		]);
	});

	test("the log may be several tables", async () => {
		const seen = await report({
			values: [NAME],
			steps: [
				{
					name: "append",
					run: exec("INSERT INTO other_events (payload) VALUES (?)", NAME),
				},
			],
			forget: exec("DELETE FROM other_events"),
			eventsTable: ["actual_events", "other_events"],
		});

		expect(eventsProblems(seen)).toEqual([
			`"${NAME}" in other_events.payload at {"id":"1"}, after append`,
		]);
	});

	test("a value the forget writes to the log and settle removes is seen", async () => {
		const seen = await report({
			values: [NAME],
			steps: [],
			forget: exec("INSERT INTO actual_events (payload) VALUES (?)", NAME),
			settle: exec("DELETE FROM actual_events"),
			eventsTable: "actual_events",
		});

		expect(eventsProblems(seen)).toEqual([
			`"${NAME}" in actual_events.payload at {"id":"1"}, after forget`,
		]);
		expect(remainingProblems(seen)).toEqual([]);
	});

	test("a model that seals everything passes: nothing need be in the clear", async () => {
		const sealed = Buffer.from(NAME).toString("base64url");

		const seen = await report({
			values: [NAME],
			steps: [
				{
					name: "append",
					run: exec("INSERT INTO actual_events (payload) VALUES (?)", sealed),
				},
			],
			forget: exec("DELETE FROM actual_events"),
			eventsTable: "actual_events",
		});

		expect(eventsProblems(seen)).toEqual([]);
		expect(remainingProblems(seen)).toEqual([]);
	});

	test("a place the scenario says holds a value, and does not, is a problem", async () => {
		const seen = await report({
			values: [NAME],
			steps: [
				{
					name: "project",
					run: exec("INSERT INTO read_model VALUES ('acc-1', 'someone else')"),
				},
			],
			forget: exec("DELETE FROM read_model"),
			eventsTable: "actual_events",
			heldIn: [{ table: "read_model", column: "name" }],
		});

		expect(remainingProblems(seen)).toEqual([
			"no value in read_model.name before forget: a clean scan of it after proves nothing",
		]);
	});

	test("a place that held a value before the forget, and none after, passes", async () => {
		const seen = await report({
			...inTheClear,
			steps: inTheClear.steps.slice(1),
			eventsTable: "actual_events",
			heldIn: [{ table: "read_model", column: "name" }],
		});

		expect(seen.held.map((each) => each.table)).toEqual(["read_model"]);
		expect(remainingProblems(seen)).toEqual([]);
	});
});
