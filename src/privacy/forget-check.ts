import type { DataError } from "@lemol/framework/core";
import { Effect } from "effect";
import type { FindValuesOptions, FoundValue } from "./find-values";

/**
 * Whether a forget leaves anything behind: the part of the conformance suite
 * that knows no store and no test runner. `privacy-pg/forget-suite` and
 * `privacy-sqlite/forget-suite` give it their scan and register its tests.
 *
 * @module privacy/forget-check
 */

/** One thing the application does that writes a subject's values. */
export interface ForgetStep<R> {
	readonly name: string;
	readonly run: Effect.Effect<unknown, unknown, R>;
}

export interface ForgetScenario<R> {
	/** The subject's declared values the steps write, as they are written. */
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
	/** The events table; `events` by default. */
	readonly eventsTable?: string | undefined;
	/** Tables the last scan leaves out: one kept by law, say. */
	readonly except?: ReadonlyArray<string> | undefined;
}

/** What the check saw. */
export interface ForgetReport {
	/** A value in the events table, and the step after which it was there. */
	readonly inEvents: ReadonlyArray<FoundValue & { readonly step: string }>;
	/** Where the values were once every step had run, before `forget`. */
	readonly held: ReadonlyArray<FoundValue>;
	/** Where the values still are after `forget`. */
	readonly remaining: ReadonlyArray<FoundValue>;
}

/** How a store scans; `findPgValues` and `findSqliteValues` are. */
export type FindValues<R> = (
	needles: ReadonlyArray<string>,
	options?: FindValuesOptions,
) => Effect.Effect<ReadonlyArray<FoundValue>, DataError, R>;

/**
 * Runs the steps, scanning the events table after each, then forgets and
 * scans every table.
 */
export const checkForgotten = <R, F>(
	find: FindValues<F>,
	scenario: ForgetScenario<R>,
): Effect.Effect<ForgetReport, unknown, R | F> =>
	Effect.gen(function* () {
		const events = scenario.eventsTable ?? "events";
		const inEvents: Array<FoundValue & { readonly step: string }> = [];

		for (const step of scenario.steps) {
			yield* step.run;

			const found = yield* find(scenario.values, { tables: [events] });

			inEvents.push(...found.map((each) => ({ ...each, step: step.name })));
		}

		const held = yield* find(scenario.values, { except: scenario.except });

		yield* scenario.forget;

		if (scenario.settle !== undefined) yield* scenario.settle;

		const remaining = yield* find(scenario.values, {
			except: scenario.except,
		});

		return { inEvents, held, remaining };
	});

const where = (found: FoundValue) =>
	`${JSON.stringify(found.value)} in ${found.table}.${found.column} at ${JSON.stringify(found.key)}`;

/** Each declared value the events table held, a line each; none when sound. */
export const eventsProblems = (report: ForgetReport): ReadonlyArray<string> =>
	report.inEvents.map((found) => `${where(found)}, after ${found.step}`);

/**
 * Each value still held after `forget`, a line each; and one when the steps
 * wrote the values nowhere, which would make a clean scan prove nothing.
 */
export const remainingProblems = (
	report: ForgetReport,
): ReadonlyArray<string> => [
	...(report.held.length === 0
		? [
				"the steps wrote none of the values anywhere before forget: a clean scan after it proves nothing",
			]
		: []),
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
