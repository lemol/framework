import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import {
	installPgEventStore,
	installSchema,
	quoteIdentifier,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	layerPgIdempotencyCleanup,
	makePgCommandBusLayer,
	prunePgIdempotencyKeys,
} from "@lemol/framework/monolith-pg";
import { Duration, Effect, Layer, Schedule } from "effect";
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
import { makeTelemetry } from "../support/telemetry";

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

/** Backends waiting for the advisory lock `key`, which is below 2^31. */
const waitingOn = (key: number) =>
	Effect.gen(function* () {
		const sql = yield* SqlClient;

		const rows = yield* sql<{ readonly waiting: string }>`
			SELECT count(*)::text AS waiting FROM pg_locks
			WHERE locktype = 'advisory' AND NOT granted
				AND classid = 0 AND objid = ${key}::bigint::oid
		`;

		return Number(rows[0]?.waiting ?? 0);
	});

/**
 * Holds the advisory lock `key` in a transaction of its own until the
 * returned function lets go. A trigger that takes the lock stops the
 * statement it fires in right there, as long as this holds it.
 */
const holdLock = async (pg: PgFixture, key: number) => {
	const holder = await pg.node(Layer.empty);
	const locked = Promise.withResolvers<void>();
	const release = Promise.withResolvers<void>();

	const held = holder.run(
		Effect.gen(function* () {
			const sql = yield* SqlClient;

			yield* sql.withTransaction(
				Effect.gen(function* () {
					yield* sql`SELECT pg_advisory_xact_lock(${key}::bigint)`;
					locked.resolve();
					yield* Effect.promise(() => release.promise);
				}),
			);
		}),
	);

	await locked.promise;

	return async () => {
		release.resolve();
		await held;
	};
};

/** A trigger on the key table that waits for the lock `key` first. */
const pauseOn = (
	key: number,
	timing: "AFTER INSERT FOR EACH STATEMENT" | "BEFORE DELETE FOR EACH ROW",
	lock: "pg_advisory_xact_lock" | "pg_advisory_xact_lock_shared",
) =>
	Effect.gen(function* () {
		const sql = yield* SqlClient;

		yield* sql.unsafe(`
			CREATE OR REPLACE FUNCTION pause_${key}() RETURNS trigger AS $fn$
			BEGIN
				PERFORM ${lock}(${key});
				RETURN ${timing.startsWith("BEFORE") ? "OLD" : "NULL"};
			END
			$fn$ LANGUAGE plpgsql
		`);
		yield* sql.unsafe(
			`CREATE TRIGGER pause_${key} ${timing.replace(" FOR", " ON command_idempotency FOR")} EXECUTE FUNCTION pause_${key}()`,
		);
	});

const unpause = (key: number) =>
	Effect.flatMap(Effect.service(SqlClient), (sql) =>
		sql.unsafe(`DROP TRIGGER IF EXISTS pause_${key} ON command_idempotency`),
	);

/** Whether each index that leads with `created_at` on `table` is valid. */
const ageIndexes = (table: string) =>
	Effect.gen(function* () {
		const sql = yield* SqlClient;

		const rows = yield* sql<{ readonly valid: boolean }>`
			SELECT i.indisvalid AS valid
			FROM pg_index i
			JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
			WHERE i.indrelid = to_regclass(${quoteIdentifier(table)})
				AND a.attname = 'created_at'
		`;

		return rows.map((row) => row.valid);
	});

const lockKey = () => 1 + Math.floor(Math.random() * 2 ** 30);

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
		const key = lockKey();
		const telemetry = makeTelemetry();

		await pg.run(insertOld(old, "3 days"));

		// Every pruner stops at the first key it deletes, holding its batch,
		// until the test lets go: all three are mid-prune at once.
		await pg.run(
			pauseOn(
				key,
				"BEFORE DELETE FOR EACH ROW",
				"pg_advisory_xact_lock_shared",
			),
		);

		const release = await holdLock(pg, key);

		try {
			const writer = await pg.node(WriteSide);
			const account = id("busy");

			await writer.run(
				dispatch({ _tag: "OpenAccount", id: account, owner: "B" }),
			);

			const pruners = await Promise.all(
				[0, 1, 2].map(() =>
					pg.node(
						layerPgIdempotencyCleanup({
							olderThan: "1 day",
							every: "20 millis",
							batchSize: 50,
						}).pipe(Layer.provide(telemetry.layer)),
					),
				),
			);

			await Promise.all(pruners.map((node) => node.run(Effect.void)));

			const paused = await pg.run(
				eventually(waitingOn(key), (waiting) => waiting === 3),
			);

			expect(paused).toBe(3);

			const keys = Array.from({ length: 20 }, () => id("live"));

			await writer.run(
				Effect.forEach(
					keys,
					(each) =>
						dispatch({ _tag: "Deposit", id: account, amount: 1n }, each),
					{ concurrency: 4 },
				).pipe(Effect.timeout("10 seconds")),
			);

			// The dispatches finished while all three prunes were still in flight.
			expect(await pg.run(waitingOn(key))).toBe(3);

			await release();

			const left = await pg.run(
				eventually(present(old), (each) => each.length === 0),
			);

			const balances = await pg.run(readBalances([account]));

			expect(left).toEqual([]);
			expect(await pg.run(present(keys))).toEqual(keys.toSorted());
			expect(balances[0]?.balance).toBe(20n);
			expect(
				telemetry.logs.filter((log) => log.message.includes("Failed")),
			).toEqual([]);
		} finally {
			await release();
			await pg.run(unpause(key));
		}
	}, 30_000);

	it("claims the key again when a prune deletes it between the claim and the read", async () => {
		const writer = await pg.node(WriteSide);
		const account = id("raced");
		const key = id("expiring");
		const lock = lockKey();

		await writer.run(
			dispatch({ _tag: "OpenAccount", id: account, owner: "R" }),
		);

		// A key past the retention, from a deposit long ago.
		await pg.run(
			Effect.flatMap(
				Effect.service(SqlClient),
				(sql) => sql`
					INSERT INTO command_idempotency (key, result, created_at)
					VALUES (${key}, ${account}, now() - interval '2 days')
				`,
			),
		);

		// The claim finds the key, then stops before it reads the result.
		await pg.run(
			pauseOn(lock, "AFTER INSERT FOR EACH STATEMENT", "pg_advisory_xact_lock"),
		);

		const release = await holdLock(pg, lock);

		try {
			const repeated = writer.run(
				dispatch({ _tag: "Deposit", id: account, amount: 5n }, key),
			);

			await pg.run(eventually(waitingOn(lock), (waiting) => waiting === 1));

			const pruned = await pg.run(
				prunePgIdempotencyKeys({ olderThan: "1 day" }),
			);

			expect(pruned).toBeGreaterThanOrEqual(1);

			await release();

			const result = await repeated;

			const row = await pg.run(
				Effect.flatMap(
					Effect.service(SqlClient),
					(sql) => sql<{ readonly result: string; readonly fresh: boolean }>`
						SELECT result, created_at > now() - interval '1 hour' AS fresh
						FROM command_idempotency WHERE key = ${key}
					`,
				),
			);

			const balances = await pg.run(readBalances([account]));

			// The key had expired, so the deposit ran, once, and says so.
			expect(result).toBe(account);
			expect(balances[0]?.balance).toBe(5n);
			expect(row).toEqual([{ result: account, fresh: true }]);
		} finally {
			await release();
			await pg.run(unpause(lock));
		}
	}, 15_000);

	it("keeps every key when the retention is infinite", async () => {
		const ancient = [id("ancient")];
		const telemetry = makeTelemetry();

		await pg.run(insertOld(ancient, "100 years"));

		const deleted = await pg.run(
			prunePgIdempotencyKeys({ olderThan: Duration.infinity }),
		);

		const node = await pg.node(
			layerPgIdempotencyCleanup({
				olderThan: Duration.infinity,
				every: "20 millis",
			}).pipe(Layer.provide(telemetry.layer)),
		);

		await node.run(Effect.sleep("100 millis"));

		expect(deleted).toBe(0);
		expect(await pg.run(present(ancient))).toEqual(ancient);
		expect(telemetry.logs).toEqual([]);
	});

	it("refuses a batch size or a cadence it cannot use", async () => {
		for (const batchSize of [
			0,
			-1,
			1.5,
			Number.NaN,
			Number.POSITIVE_INFINITY,
		]) {
			expect(() => layerPgIdempotencyCleanup({ batchSize })).toThrow(
				RangeError,
			);

			const exit = await pg.run(
				Effect.exit(prunePgIdempotencyKeys({ batchSize })),
			);

			expect(String(exit)).toContain("RangeError");
		}

		for (const every of [
			Duration.zero,
			Duration.infinity,
			-1,
			Duration.negativeInfinity,
		]) {
			expect(() => layerPgIdempotencyCleanup({ every })).toThrow(RangeError);
		}
	});

	it("refuses a negative retention", async () => {
		// A key just claimed: a retention in the future would delete it.
		const live = [id("live")];

		await pg.run(insertOld(live, "1 second"));

		for (const olderThan of [-1, -1000, Duration.negativeInfinity]) {
			expect(() => layerPgIdempotencyCleanup({ olderThan })).toThrow(
				RangeError,
			);

			const exit = await pg.run(
				Effect.exit(prunePgIdempotencyKeys({ olderThan })),
			);

			expect(String(exit)).toContain("RangeError");
		}

		expect(await pg.run(present(live))).toEqual(live);
	});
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

	it("installs again without waiting for a dispatch in flight", async () => {
		await pg.run(installPgCommandBus());

		const holder = await pg.node(Layer.empty);
		const inserted = Promise.withResolvers<void>();
		const release = Promise.withResolvers<void>();

		// A dispatch that has claimed its key and not yet committed.
		const open = holder.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;

				yield* sql.withTransaction(
					Effect.gen(function* () {
						yield* sql`INSERT INTO command_idempotency (key) VALUES ('in-flight')`;
						inserted.resolve();
						yield* Effect.promise(() => release.promise);
					}),
				);
			}),
		);

		await inserted.promise;

		try {
			await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					// Building the index again would wait for the open insert.
					yield* sql.withTransaction(
						Effect.andThen(
							sql`SET LOCAL lock_timeout = '1s'`,
							installPgCommandBus(),
						),
					);
				}),
			);
		} finally {
			release.resolve();
			await open;
		}
	});

	it("ignores an index of its name that belongs to another table on the search path", async () => {
		const other = `${pg.schema}_other`;

		await pg.run(
			installSchema([
				`CREATE SCHEMA ${quoteIdentifier(other)}`,
				`CREATE TABLE ${quoteIdentifier(other)}.keys_a (key TEXT PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL DEFAULT now())`,
				`CREATE INDEX keys_a_created_at_idx ON ${quoteIdentifier(other)}.keys_a (created_at)`,
				`CREATE TABLE keys_a (key TEXT PRIMARY KEY, result TEXT NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT now())`,
			]),
		);

		try {
			await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql.withTransaction(
						Effect.andThen(
							sql.unsafe(
								`SET LOCAL search_path TO ${quoteIdentifier(pg.schema)}, ${quoteIdentifier(other)}`,
							),
							installPgCommandBus({ idempotencyTable: "keys_a" }),
						),
					);
				}),
			);

			expect(await pg.run(ageIndexes(`${pg.schema}.keys_a`))).toEqual([true]);
		} finally {
			await pg.run(
				installSchema([`DROP SCHEMA ${quoteIdentifier(other)} CASCADE`]),
			);
		}
	});

	it("indexes a table whose name leaves no room for a suffix, once", async () => {
		const table = "k".repeat(63);

		await pg.run(installPgCommandBus({ idempotencyTable: table }));
		await pg.run(installPgCommandBus({ idempotencyTable: table }));

		expect(await pg.run(ageIndexes(table))).toEqual([true]);
	});

	it("installs a table whose name holds quotes and dollars", async () => {
		const table = `${pg.schema}.O'Hare$do$`;

		await pg.run(installPgCommandBus({ idempotencyTable: table }));
		await pg.run(installPgCommandBus({ idempotencyTable: table }));

		expect(await pg.run(ageIndexes(table))).toEqual([true]);
	});

	it("builds a usable index beside an invalid one a failed concurrent build left", async () => {
		await pg.run(
			installSchema([
				`CREATE TABLE keys_b (key TEXT PRIMARY KEY, result TEXT NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT now())`,
				`INSERT INTO keys_b (key) VALUES ('one'), ('two')`,
			]),
		);

		// Two keys of one transaction share a created_at: the build fails.
		const failed = await pg.run(
			Effect.exit(
				Effect.flatMap(Effect.service(SqlClient), (sql) =>
					sql.unsafe(
						"CREATE UNIQUE INDEX CONCURRENTLY keys_b_created_at_idx ON keys_b (created_at)",
					),
				),
			),
		);

		expect(failed._tag).toBe("Failure");
		expect(await pg.run(ageIndexes("keys_b"))).toEqual([false]);

		await pg.run(installPgCommandBus({ idempotencyTable: "keys_b" }));

		expect((await pg.run(ageIndexes("keys_b"))).toSorted()).toEqual([
			false,
			true,
		]);
	});
});
