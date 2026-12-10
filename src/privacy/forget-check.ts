import type { DataError } from "@lemol/framework/core";
import { Effect } from "effect";
import {
	type FindValuesOptions,
	type FoundValue,
	appendAll,
} from "./find-values";

/**
 * Whether a forget leaves anything behind: the part of the conformance suite
 * that knows no store and no test runner. `privacy-pg/forget-suite` and
 * `privacy-sqlite/forget-suite` give it their scan and register its tests.
 *
 * @module privacy/forget-check
 */

/**
 * One thing the application does that writes a subject's values. Its `run`
 * should fail when it did not do what its name says — no event appended, no
 * snapshot written, no message queued, a handler that failed some other way
 * — so a clean scan is a scan of something.
 */
export interface ForgetStep<R> {
	readonly name: string;
	readonly run: Effect.Effect<unknown, unknown, R>;
}

/** Where a value must be before the forget, in the clear: a read model. */
export interface HeldIn {
	readonly table: string;
	readonly column?: string | undefined;
}

export interface ForgetScenario<R> {
	/**
	 * The subject's declared values the steps write, as they are written: at
	 * least one, and none empty.
	 */
	readonly values: ReadonlyArray<string>;
	/**
	 * What the application does with the subject before it is forgotten, in
	 * order: append, snapshot, project, queue, fail a handler. The suite
	 * cannot invent them for a model it does not know.
	 */
	readonly steps: ReadonlyArray<ForgetStep<R>>;
	/** Forgets the subject. */
	readonly forget: Effect.Effect<unknown, unknown, R>;
	/**
	 * Runs after `forget`, before the last scan: brings read models behind a
	 * checkpoint up to the marker.
	 */
	readonly settle?: Effect.Effect<unknown, unknown, R> | undefined;
	/**
	 * The tables the log is in: `events` by default. At least one, and each
	 * must exist: a name that is no table, or no name at all, fails the check
	 * rather than read as clean.
	 */
	readonly eventsTable?: string | ReadonlyArray<string> | undefined;
	/**
	 * Where the steps put a value in the clear, to be found before the
	 * forget: a read model, a failure kept in full. Each must hold one, or
	 * its clean scan after the forget proves nothing. None by default: a
	 * model that seals everything holds no value in the clear anywhere.
	 */
	readonly heldIn?: ReadonlyArray<HeldIn> | undefined;
	/** Tables the last scan leaves out: one kept by law, say. */
	readonly except?: ReadonlyArray<string> | undefined;
}

/** What the check saw. */
export interface ForgetReport {
	/**
	 * A value in the log, and the moment it was seen there: after a step, by
	 * its name, or after `forget` or `settle`.
	 */
	readonly inEvents: ReadonlyArray<FoundValue & { readonly step: string }>;
	/** Where the values were once every step had run, before `forget`. */
	readonly held: ReadonlyArray<FoundValue>;
	/** Each place `heldIn` names that held no value before `forget`. */
	readonly notHeld: ReadonlyArray<HeldIn>;
	/** Where the values still are after `forget`. */
	readonly remaining: ReadonlyArray<FoundValue>;
}

/**
 * A scenario the check cannot prove anything with: no value to look for, or
 * no log to look in. It fails before any step runs.
 */
export class InvalidForgetScenario extends Error {
	override readonly name = "InvalidForgetScenario";
}

/** How a store scans; `findPgValues` and `findSqliteValues` are. */
export type FindValues<R> = (
	needles: ReadonlyArray<string>,
	options?: FindValuesOptions,
) => Effect.Effect<ReadonlyArray<FoundValue>, DataError, R>;

/**
 * Runs the steps, scanning the log after each, then forgets and settles,
 * scanning the log after each of those too, and scans every table before
 * the forget and after it. A scan sees the database between two of these
 * operations: a value written and removed within one is not seen.
 */
export const checkForgotten = <R, F>(
	find: FindValues<F>,
	scenario: ForgetScenario<R>,
): Effect.Effect<ForgetReport, unknown, R | F> =>
	Effect.gen(function* () {
		const events =
			typeof scenario.eventsTable === "string"
				? [scenario.eventsTable]
				: (scenario.eventsTable ?? ["events"]);

		// An empty selector reads no table, and an empty value matches none:
		// either would let every scan read as clean.
		if (events.length === 0) {
			return yield* Effect.fail(
				new InvalidForgetScenario(
					"eventsTable names no table: the log would never be scanned",
				),
			);
		}

		if (
			scenario.values.length === 0 ||
			scenario.values.some((value) => value === "")
		) {
			return yield* Effect.fail(
				new InvalidForgetScenario(
					"values must hold at least one value, and no empty one: there is nothing to look for",
				),
			);
		}

		const inEvents: Array<FoundValue & { readonly step: string }> = [];

		const scanLog = (step: string) =>
			Effect.map(find(scenario.values, { tables: events }), (found) => {
				appendAll(
					inEvents,
					found.map((each) => ({ ...each, step })),
				);
			});

		// Before anything: a log that is not where the scenario says fails here.
		yield* scanLog("nothing");

		for (const step of scenario.steps) {
			yield* step.run;
			yield* scanLog(step.name);
		}

		const held = yield* find(scenario.values, { except: scenario.except });

		const notHeld = (scenario.heldIn ?? []).filter(
			(place) =>
				!held.some(
					(found) =>
						found.table === place.table &&
						(place.column === undefined || found.column === place.column),
				),
		);

		yield* scenario.forget;
		yield* scanLog("forget");

		if (scenario.settle !== undefined) {
			yield* scenario.settle;
			yield* scanLog("settle");
		}

		const remaining = yield* find(scenario.values, {
			except: scenario.except,
		});

		return { inEvents, held, notHeld, remaining };
	});

const where = (found: FoundValue) =>
	`${JSON.stringify(found.value)} in ${found.table}.${found.column} at ${JSON.stringify(found.key)}`;

/** Each declared value the log held, a line each; none when sound. */
export const eventsProblems = (report: ForgetReport): ReadonlyArray<string> =>
	report.inEvents.map((found) => `${where(found)}, after ${found.step}`);

/**
 * Each value still held after `forget`, a line each; and one for each place
 * `heldIn` names that held nothing before it, where a clean scan after it
 * would prove nothing.
 */
export const remainingProblems = (
	report: ForgetReport,
): ReadonlyArray<string> => [
	...report.notHeld.map(
		(place) =>
			`no value in ${place.table}${place.column === undefined ? "" : `.${place.column}`} before forget: a clean scan of it after proves nothing`,
	),
	...report.remaining.map(where),
];

/** A forget that left something behind, or a declared value in the log. */
export class SubjectNotForgotten extends Error {
	override readonly name = "SubjectNotForgotten";
	readonly problems: ReadonlyArray<string>;

	constructor(problems: ReadonlyArray<string>) {
		super(
			`The subject is not forgotten:\n${problems.map((line) => `  ${line}`).join("\n")}`,
		);
		this.problems = problems;
	}
}

/** Throws a `SubjectNotForgotten` naming every table, unless the report is clean. */
export const assertForgotten = (report: ForgetReport): void => {
	const problems = [...eventsProblems(report), ...remainingProblems(report)];

	if (problems.length > 0) throw new SubjectNotForgotten(problems);
};
