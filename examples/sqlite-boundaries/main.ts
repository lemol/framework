/**
 * Rules that span entities, kept by tags and a conditional append, on SQLite.
 *
 *   bun examples/sqlite-boundaries/main.ts
 *   SQLITE_DRIVER=node bun examples/sqlite-boundaries/main.ts
 *
 * Shows: a username unique across users, with no aggregate to own it, and a
 * seat on a course that a student takes only while the course has one left
 * and the student is below a limit of their own — one decision over two tags.
 * Two registrations of the same name race: both read before either appends,
 * so both decide the name is free, and exactly one of the two overlapping
 * appends commits. SQLite holds one writer, so the check and the insert
 * commit in one transaction and the loser fails its condition; across
 * connections it first waits for the writer, up to the busy timeout, and
 * fails with `StorageError` when the wait expires. The domain is
 * `campus/domain.ts`, and knows no store.
 */
import { decide } from "@lemol/framework/core";
import {
	makeEventTagsTableSql,
	makeEventsTableSql,
	makeSqliteTaggedEventStore,
} from "@lemol/framework/eventstore-sqlite";
import { layerSqlite as layerBunSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { layerSqlite as layerNodeSqlite } from "@lemol/framework/eventstore-sqlite/node-sqlite";
import { Deferred, Effect, Ref } from "effect";
import { say } from "../bank/domain";
import {
	campusSource,
	defineCourse,
	joinCourse,
	register,
	registration,
} from "../campus/domain";
import { describeCampus } from "../campus/inspect";
import { expectDescribed } from "../inspect";

// Changing drivers is changing which module `layerSqlite` comes from.
const layerSqlite =
	process.env.SQLITE_DRIVER === "node" ? layerNodeSqlite : layerBunSqlite;

const Database = layerSqlite({
	dbPath: process.env.SQLITE_PATH ?? ":memory:",
	schemaStatements: [makeEventsTableSql(), makeEventTagsTableSql()],
});

const outcome = <A, E extends { readonly _tag: string }, R>(
	effect: Effect.Effect<A, E, R>,
) =>
	effect.pipe(
		Effect.as("ok"),
		Effect.catch((error) => Effect.succeed(error._tag)),
	);

/** Resolves once `parties` fibers have reached it. */
const makeBarrier = (parties: number) =>
	Effect.gen(function* () {
		const arrived = yield* Ref.make(0);
		const open = yield* Deferred.make<void>();

		return Effect.gen(function* () {
			if ((yield* Ref.updateAndGet(arrived, (n) => n + 1)) === parties) {
				yield* Deferred.succeed(open, undefined);
			}

			yield* Deferred.await(open);
		});
	});

const program = Effect.gen(function* () {
	const store = yield* makeSqliteTaggedEventStore(campusSource);

	yield* say("1. Two users register the name ana at once");

	// Both decisions read before either appends, so both find the name free.
	const bothRead = yield* makeBarrier(2);

	const racing = (id: string) => {
		const { decision, choose } = registration(id, "ana");

		return outcome(
			decide(store, decision, (taken) =>
				Effect.andThen(bothRead, choose(taken)),
			),
		);
	};

	const race = yield* Effect.all([racing("u-1"), racing("u-2")], {
		concurrency: "unbounded",
	});

	yield* say(`    u-1: ${race[0]}, u-2: ${race[1]}`);
	yield* say(
		`    one commits, the other: ${race.find((each) => each !== "ok")}`,
	);

	const third = yield* outcome(register(store, "u-3", "ana"));
	const other = yield* outcome(register(store, "u-3", "bea"));

	yield* say(`    later, u-3 as ana: ${third}; as bea: ${other}`);

	yield* say("2. Courses, and students who may take two each");
	yield* defineCourse(store, "algebra", 2);
	yield* defineCourse(store, "logic", 5);
	yield* defineCourse(store, "music", 5);

	const joins: ReadonlyArray<readonly [string, string]> = [
		["bob", "algebra"],
		["cid", "algebra"],
		["dan", "algebra"],
		["bob", "logic"],
		["bob", "music"],
		["cid", "algebra"],
		["eve", "history"],
	];

	const results: string[] = [];

	for (const [student, course] of joins) {
		const result = yield* outcome(joinCourse(store, student, course));

		results.push(result);
		yield* say(`    ${student} joins ${course}: ${result}`);
	}

	const { events } = yield* store.query({
		items: [{ types: ["StudentJoinedCourse"], tags: ["student:bob"] }],
	});

	const bob = events.map(({ event }) =>
		event._tag === "StudentJoinedCourse" ? event.course : "",
	);

	yield* say(`    bob takes ${bob.join(", ")}`);

	return { race: race.toSorted(), third, other, results, bob };
});

const result = await Effect.runPromise(Effect.provide(program, Database));

const expected = {
	race: ["AppendConditionFailed", "ok"],
	third: "UsernameTaken",
	other: "ok",
	results: [
		"ok",
		"ok",
		"CourseFull",
		"ok",
		"StudentAtLimit",
		"AlreadyJoined",
		"NoSuchCourse",
	],
	bob: ["algebra", "logic"],
};

if (JSON.stringify(result) !== JSON.stringify(expected)) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}

console.log("exactly one ana; bob takes algebra, logic");

// What it declares, described, and checked like the rest of its outcome.
expectDescribed(describeCampus("campus"), {
	aggregates: ["Campus"],
	personal: 0,
});
