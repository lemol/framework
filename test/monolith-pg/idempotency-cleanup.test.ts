import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import {
	installPgEventStore,
	installSchema,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	layerPgIdempotencyCleanup,
	makePgCommandBusLayer,
	prunePgIdempotencyKeys,
} from "@lemol/framework/monolith-pg";
import { Effect, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type AccountCommand,
	type AccountError,
	type AccountRepository,
	AccountRepositoryLive,
	BALANCES_TABLE_SQL,
	accountWorkflows,
	balancesProjection,
	readBalances,
} from "../support/account";
import { eventually } from "../support/eventually";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";

const Bus = PgCommandBus<AccountCommand, AccountError>();

const WriteSide = makePgCommandBusLayer<
	AccountCommand,
	AccountError,
	AccountRepository
>({
	workflows: accountWorkflows,
	projections: [balancesProjection],
	// Concurrent deposits meet on one account.
	conflictRetry: Schedule.spaced("2 millis"),
}).pipe(Layer.provideMerge(AccountRepositoryLive));

const dispatch = (command: AccountCommand, idempotencyKey?: string) =>
	Effect.flatMap(Effect.service(Bus), (bus) =>
		bus.dispatch(command, { idempotencyKey }),
	);

const id = (name: string) => `${name}-${crypto.randomUUID()}`;

/** Keys as a dispatch long ago would have left them. */
const insertOld = (keys: ReadonlyArray<string>, age: string) =>
	Effect.gen(function* () {
		const sql = yield* SqlClient;

		yield* sql`
			INSERT INTO command_idempotency (key, result, created_at)
			SELECT key, 'old', now() - ${age}::interval
			FROM jsonb_array_elements_text(${JSON.stringify(keys)}::text::jsonb) AS key
		`;
	});

const present = (keys: ReadonlyArray<string>) =>
	Effect.gen(function* () {
		const sql = yield* SqlClient;

		const rows = yield* sql<{ readonly key: string }>`
			SELECT key FROM command_idempotency
			WHERE key IN (SELECT jsonb_array_elements_text(${JSON.stringify(keys)}::text::jsonb))
		`;

		return rows.map((row) => row.key).toSorted();
	});

describe.skipIf(!pgAvailable)("pruning idempotency keys", () => {
	let pg: PgFixture;

	beforeAll(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgCommandBus());
		await pg.run(installSchema([BALANCES_TABLE_SQL]));
	});

	afterEach(() => pg.closeNodes());

	afterAll(() => pg.teardown());

	it("deletes keys older than the retention and keeps recent ones", async () => {
		const old = Array.from({ length: 25 }, () => id("old"));
		const recent = Array.from({ length: 5 }, () => id("recent"));

		const result = await pg.run(
			Effect.gen(function* () {
				yield* insertOld(old, "2 days");
				yield* insertOld(recent, "1 hour");

				// Batches smaller than the backlog: it takes several.
				const deleted = yield* prunePgIdempotencyKeys({
					olderThan: "1 day",
					batchSize: 10,
				});

				return {
					deleted,
					old: yield* present(old),
					recent: yield* present(recent),
				};
			}),
		);

		expect(result.deleted).toBeGreaterThanOrEqual(old.length);
		expect(result.old).toEqual([]);
		expect(result.recent).toEqual(recent.toSorted());
	});

	it("answers a repeated dispatch inside the retention with the first result", async () => {
		const node = await pg.node(WriteSide);
		const account = id("kept");
		const key = id("key");

		const result = await node.run(
			Effect.gen(function* () {
				yield* dispatch({ _tag: "OpenAccount", id: account, owner: "K" });

				const first = yield* dispatch(
					{ _tag: "Deposit", id: account, amount: 7n },
					key,
				);

				yield* prunePgIdempotencyKeys({ olderThan: "1 hour" });

				const repeat = yield* dispatch(
					{ _tag: "Deposit", id: account, amount: 7n },
					key,
				);

				return { first, repeat, balances: yield* readBalances([account]) };
			}),
		);

		expect(result.first).toBe(account);
		expect(result.repeat).toBe(account);
		expect(result.balances[0]?.balance).toBe(7n);
	});

	it("runs on three instances at once without failing or holding up a dispatch", async () => {
		const old = Array.from({ length: 3000 }, () => id("backlog"));

		await pg.run(insertOld(old, "3 days"));

		const pruners = await Promise.all(
			[0, 1, 2].map(() =>
				pg.node(
					layerPgIdempotencyCleanup({
						olderThan: "1 day",
						every: "20 millis",
						batchSize: 50,
					}),
				),
			),
		);

		const writer = await pg.node(WriteSide);
		const account = id("busy");

		// Building the nodes started the pruners; dispatch while they work.
		await Promise.all(pruners.map((node) => node.run(Effect.void)));

		const dispatched = await writer.run(
			Effect.gen(function* () {
				yield* dispatch({ _tag: "OpenAccount", id: account, owner: "B" });

				const keys = Array.from({ length: 20 }, () => id("live"));

				yield* Effect.forEach(
					keys,
					(key) => dispatch({ _tag: "Deposit", id: account, amount: 1n }, key),
					{ concurrency: 4 },
				).pipe(Effect.timeout("10 seconds"));

				return keys;
			}),
		);

		const left = await pg.run(
			eventually(present(old), (keys) => keys.length === 0),
		);

		const balances = await pg.run(readBalances([account]));

		expect(left).toEqual([]);
		expect(await pg.run(present(dispatched))).toEqual(dispatched.toSorted());
		expect(balances[0]?.balance).toBe(20n);
	}, 30_000);
});

describe.skipIf(!pgAvailable)("installing the command bus over 0.3.0", () => {
	let pg: PgFixture;

	beforeAll(async () => {
		pg = await makePgFixture();
	});

	afterAll(() => pg.teardown());

	it("adds the index the pruner reads by, from every instance at once", async () => {
		// The idempotency table as 0.3.0 created it, with a key in it.
		await pg.run(
			installSchema([
				`CREATE TABLE command_idempotency (
    key TEXT PRIMARY KEY,
    result TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
  )`,
				`INSERT INTO command_idempotency (key, result) VALUES ('kept', 'a-1')`,
			]),
		);

		const nodes = await Promise.all([0, 1, 2].map(() => pg.node(Layer.empty)));

		await Promise.all(nodes.map((node) => node.run(installPgCommandBus())));

		const result = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;

				const indexes = yield* sql<{ readonly definition: string }>`
					SELECT indexdef AS definition FROM pg_indexes
					WHERE schemaname = current_schema()
						AND tablename = 'command_idempotency'
				`;

				const keys = yield* sql<{ readonly result: string }>`
					SELECT result FROM command_idempotency WHERE key = 'kept'
				`;

				return { indexes: indexes.map((row) => row.definition), keys };
			}),
		);

		expect(result.indexes).toContainEqual(
			expect.stringContaining("(created_at)"),
		);
		expect(result.keys).toEqual([{ result: "a-1" }]);
	});
});
