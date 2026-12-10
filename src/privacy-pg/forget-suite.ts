import { beforeAll, describe, expect, test } from "bun:test";
import {
	type ForgetReport,
	type ForgetScenario,
	checkForgotten,
	eventsProblems,
	remainingProblems,
} from "@lemol/framework/privacy";
import { Effect, type Layer } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";
import { findPgValues } from "./find-values";

/**
 * The conformance suite of a forget on Postgres: an application runs it
 * over its own model, with its own wiring, as SQLite drivers run theirs.
 *
 * @module privacy-pg/forget-suite
 */

export interface PgForgetSuite<R> extends ForgetScenario<R | SqlClient> {
	/** The application's wiring, on a database of its own for this run. */
	readonly layer: () => Layer.Layer<R | SqlClient, unknown>;
}

/** `checkForgotten` with the Postgres scan: what a test of its own runs. */
export const checkPgForgotten = <R>(
	scenario: ForgetScenario<R>,
): Effect.Effect<ForgetReport, unknown, R | SqlClient> =>
	checkForgotten(findPgValues, scenario);

/**
 * Registers the suite with `bun:test`: it runs the steps, forgets, and
 * holds that no declared value was ever in the events table and that no
 * table still holds one. A failure names each table, column and row.
 */
export const runPgForgetSuite = <R>(
	name: string,
	suite: PgForgetSuite<R>,
): void => {
	describe(`forget suite [${name}]`, () => {
		let report: ForgetReport;

		beforeAll(async () => {
			report = await Effect.runPromise(
				Effect.scoped(
					checkPgForgotten(suite).pipe(Effect.provide(suite.layer())),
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
