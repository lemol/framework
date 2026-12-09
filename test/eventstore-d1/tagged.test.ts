import { afterAll, describe, expect, it } from "bun:test";
import { queryAll } from "@lemol/framework/core";
import {
	installD1EventStore,
	makeD1Database,
	makeD1EventStoreSchemaSql,
	makeD1TaggedEventStore,
} from "@lemol/framework/eventstore-d1";
import {
	SqliteAsyncDatabase,
	makeEventTagsTableSql,
} from "@lemol/framework/eventstore-sqlite";
import { Effect } from "effect";
import { closeD1, openD1 } from "../support/sqlite";
import {
	SpecEventCodec,
	runTaggedStoreSuite,
} from "../support/tagged-store-suite";

afterAll(() => closeD1());

const openStore = async () => {
	const d1 = await openD1();
	const db = makeD1Database(d1);

	await Effect.runPromise(
		Effect.provideService(installD1EventStore(), SqliteAsyncDatabase, db),
	);

	const store = await Effect.runPromise(
		Effect.provideService(
			makeD1TaggedEventStore({
				aggregateType: "Spec",
				events: SpecEventCodec,
				schemaVersion: 1,
			}),
			SqliteAsyncDatabase,
			db,
		),
	);

	return { db, store };
};

runTaggedStoreSuite("Cloudflare D1", async () => {
	const { store } = await openStore();

	return { store };
});

describe("a D1 tagged store", () => {
	it("is installed with its tags table", () => {
		expect(makeD1EventStoreSchemaSql()).toContain(makeEventTagsTableSql());
	});

	it("is refused without its tags table, naming the table's maker", async () => {
		const d1 = await openD1();
		const db = makeD1Database(d1);

		const message = await Effect.runPromise(
			Effect.provideService(
				makeD1TaggedEventStore({
					aggregateType: "Spec",
					events: SpecEventCodec,
					schemaVersion: 1,
				}),
				SqliteAsyncDatabase,
				db,
			).pipe(
				Effect.as("made"),
				Effect.catch((error) =>
					Effect.succeed((error as { message: string }).message),
				),
			),
		);

		expect(message).toContain("events_tags");
		expect(message).toContain("makeEventTagsTableSql");
	});

	it("commits exactly one of two concurrent appends with overlapping conditions", async () => {
		const { db, store } = await openStore();
		const query = { items: [{ tags: ["username:ana"] }] };
		const { position } = await Effect.runPromise(store.query(query));

		const outcomes = await Effect.runPromise(
			Effect.all(
				[1, 2].map((n) =>
					store
						.appendIf(
							[
								{
									event: { _tag: "A", n },
									tags: ["username:ana", `user:u-${n}`],
								},
							],
							{ failIfEventsMatch: query, after: position },
						)
						.pipe(
							Effect.as("committed"),
							Effect.catch((error) => Effect.succeed(error._tag)),
						),
				),
				{ concurrency: "unbounded" },
			),
		);

		expect(outcomes.filter((each) => each === "committed")).toHaveLength(1);
		expect(
			outcomes.filter((each) => each === "AppendConditionFailed"),
		).toHaveLength(1);

		// The refused batch wrote neither events nor tags.
		const read = await Effect.runPromise(store.query(query));

		expect(read.events).toHaveLength(1);

		const tags = await Effect.runPromise(
			Effect.promise(() => db.all("SELECT tag FROM events_tags")),
		);

		expect(tags).toHaveLength(2);
	});

	it("refuses a condition too large for one statement with a typed error, writing nothing", async () => {
		const { db, store } = await openStore();
		const wide = {
			items: [
				{
					tags: Array.from({ length: 150 }, (_, index) => `tag:${index}`),
				},
			],
		};

		const outcome = await Effect.runPromise(
			store
				.appendIf([{ event: { _tag: "A", n: 1 }, tags: ["username:ana"] }], {
					failIfEventsMatch: wide,
				})
				.pipe(
					Effect.as("committed"),
					Effect.catch((error) => Effect.succeed(error)),
				),
		);

		expect(outcome).toMatchObject({ _tag: "ConditionTooLarge" });

		const read = await Effect.runPromise(store.query(queryAll));

		expect(read.events).toEqual([]);

		const tags = await Effect.runPromise(
			Effect.promise(() => db.all("SELECT tag FROM events_tags")),
		);

		expect(tags).toEqual([]);
	});
});
