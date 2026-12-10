import { beforeAll, describe, expect, test } from "bun:test";
import type {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	type FindValues,
	type ForgetReport,
	type ForgetScenario,
	checkForgotten,
	eventsProblems,
	remainingProblems,
} from "@lemol/framework/privacy";
import { Effect, type Layer } from "effect";
import { findSqliteAsyncValues, findSqliteValues } from "./find-values";

/**
 * The conformance suite of a forget on SQLite, D1 and libSQL: an
 * application runs it over its own model, with its own wiring, as SQLite
 * drivers run theirs.
 *
 * @module privacy-sqlite/forget-suite
 */

export interface SqliteForgetSuite<R, D> extends ForgetScenario<R | D> {
	/** The application's wiring, on a database of its own for this run. */
	readonly layer: () => Layer.Layer<R | D, unknown>;
}

/** `checkForgotten` with the scan of a synchronous `SqliteDatabase`. */
export const checkSqliteForgotten = <R>(
	scenario: ForgetScenario<R>,
): Effect.Effect<ForgetReport, unknown, R | SqliteDatabase> =>
	checkForgotten(findSqliteValues, scenario);

/** `checkForgotten` with the scan of a `SqliteAsyncDatabase`: D1, libSQL. */
export const checkSqliteAsyncForgotten = <R>(
	scenario: ForgetScenario<R>,
): Effect.Effect<ForgetReport, unknown, R | SqliteAsyncDatabase> =>
	checkForgotten(findSqliteAsyncValues, scenario);

const register = <R, D>(
	name: string,
	find: FindValues<D>,
	suite: SqliteForgetSuite<R, D>,
) => {
	describe(`forget suite [${name}]`, () => {
		let report: ForgetReport;

		beforeAll(async () => {
			report = await Effect.runPromise(
				Effect.scoped(
					checkForgotten(find, suite).pipe(Effect.provide(suite.layer())),
				),
			);
		});

		test("no declared value reaches the events table", () => {
			expect(eventsProblems(report)).toEqual([]);
		});

		test("nothing the framework stores holds a value once the subject is forgotten", () => {
			expect(remainingProblems(report)).toEqual([]);
		});
	});
};

/**
 * Registers the suite with `bun:test` on a synchronous `SqliteDatabase`: it
 * runs the steps, forgets, and holds that no declared value was ever in the
 * events table and that no table still holds one. A failure names each
 * table, column and row.
 */
export const runSqliteForgetSuite = <R>(
	name: string,
	suite: SqliteForgetSuite<R, SqliteDatabase>,
): void => register(name, findSqliteValues, suite);

/** `runSqliteForgetSuite` on a `SqliteAsyncDatabase`: D1, libSQL. */
export const runSqliteAsyncForgetSuite = <R>(
	name: string,
	suite: SqliteForgetSuite<R, SqliteAsyncDatabase>,
): void => register(name, findSqliteAsyncValues, suite);
