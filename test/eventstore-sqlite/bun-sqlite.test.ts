import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { makeEventsTableSql } from "../../src/eventstore-sqlite";
import {
	initSqliteDb,
	makeBunSqliteAsyncDatabase,
} from "../../src/eventstore-sqlite/bun-sqlite";

describe("makeBunSqliteAsyncDatabase", () => {
	let raw: Database;

	beforeEach(() => {
		raw = new Database(":memory:");
		raw.exec(
			"CREATE TABLE items (id TEXT PRIMARY KEY, count INTEGER NOT NULL);",
		);
	});

	afterEach(() => {
		raw.close();
	});

	it("executes batch statements in one transaction and reports affected rows", async () => {
		const db = makeBunSqliteAsyncDatabase(raw);
		const results = await db.batch([
			{ sql: "INSERT INTO items (id, count) VALUES (?, ?)", params: ["a", 10] },
			{ sql: "INSERT INTO items (id, count) VALUES (?, ?)", params: ["b", 20] },
			{ sql: "UPDATE items SET count = count + 5 WHERE id = ?", params: ["a"] },
		]);

		expect(results).toEqual([
			{ affectedRows: 1 },
			{ affectedRows: 1 },
			{ affectedRows: 1 },
		]);

		const rows = await db.all<{ id: string; count: bigint }>(
			"SELECT id, count FROM items ORDER BY id ASC",
		);

		expect(rows).toEqual([
			{ id: "a", count: 15n },
			{ id: "b", count: 20n },
		]);
	});

	it("rolls back all batch statements when a later statement fails", async () => {
		const db = makeBunSqliteAsyncDatabase(raw);

		await expect(
			db.batch([
				{
					sql: "INSERT INTO items (id, count) VALUES (?, ?)",
					params: ["first", 1],
				},
				{
					sql: "INSERT INTO items (id, count) VALUES (?, ?)",
					params: ["second", 2],
				},
				// Duplicate primary key failure
				{
					sql: "INSERT INTO items (id, count) VALUES (?, ?)",
					params: ["first", 3],
				},
			]),
		).rejects.toThrow();

		const rows = await db.all("SELECT id FROM items");

		expect(rows).toHaveLength(0);
	});
});

const CONCURRENT_OPENERS = 8;
// Failure detection, not timing: spawning takes tens of milliseconds, so these
// only fire when something is structurally stuck.
const STARTUP_TIMEOUT_MS = 30_000;
const FINISH_TIMEOUT_MS = 30_000;
const POLL_MS = 10;
// How long the parent holds its write lock after releasing the openers. This
// is a window, not a tuned sleep: openers poll for release every 5ms (400x
// margin below) and the busy timeout is 10s (5x above), so any value with
// orders of magnitude on both sides behaves identically.
const CONTENTION_WINDOW_MS = 2_000;

// Each opener runs the real initSqliteDb (WAL pragma + schema) plus one write,
// exactly like a consumer open, then records its outcome. Openers must be
// separate processes: SQLite's file locks are per-process, so threads in one
// process cannot reproduce inter-process lock contention.
const OPENER_SCRIPT = `
const fs = require("node:fs");
(async () => {
	const dir = process.env.OPENER_DIR;
	const id = process.env.OPENER_ID;
	const finish = (ok, error) => {
		fs.writeFileSync(dir + "/done-" + id + ".json", JSON.stringify({ id: Number(id), ok, error }));
	};
	try {
		const mod = await import(process.env.OPENER_MODULE);
		fs.writeFileSync(dir + "/ready-" + id, "ready");
		const deadline = Date.now() + 30000;
		while (!fs.existsSync(dir + "/go") && Date.now() < deadline) {
			await Bun.sleep(5);
		}
		if (!fs.existsSync(dir + "/go")) {
			finish(false, "timed out waiting for release");
			return;
		}
		try {
			const db = mod.initSqliteDb({
				dbPath: process.env.OPENER_DB,
				schemaStatements: JSON.parse(process.env.OPENER_SCHEMA),
			});
			db.exec("INSERT INTO probe_writes (id) VALUES ('w" + id + "')");
			db.close();
			finish(true);
		} catch (err) {
			const code = err && err.code ? err.code + ": " : "";
			const message = err && err.message ? err.message : String(err);
			finish(false, code + message);
		}
	} catch (err) {
		const message = err && err.message ? err.message : String(err);
		finish(false, "setup: " + message);
	}
})();
`;

interface OpenerResult {
	readonly id: number;
	readonly ok: boolean;
	readonly error?: string;
}

async function waitForFiles(
	dir: string,
	names: ReadonlyArray<string>,
	timeoutMs: number,
): Promise<boolean> {
	const deadline = Date.now() + timeoutMs;

	while (Date.now() < deadline) {
		if (names.every((name) => fs.existsSync(path.join(dir, name)))) {
			return true;
		}

		await Bun.sleep(POLL_MS);
	}

	return names.every((name) => fs.existsSync(path.join(dir, name)));
}

describe("initSqliteDb", () => {
	it("opens one existing file store from many processes concurrently; all writes succeed", async () => {
		const dir = fs.mkdtempSync(
			path.join(os.tmpdir(), "framework-init-sqlite-"),
		);

		const procs: Array<ReturnType<typeof Bun.spawn>> = [];
		let holder: Database | undefined;

		try {
			const dbPath = path.join(dir, "store.db");
			const schema = [
				makeEventsTableSql("events"),
				"CREATE TABLE IF NOT EXISTS probe_writes (id TEXT PRIMARY KEY);",
			];

			// An existing store, already in WAL mode like a real consumer
			// store: the WAL pragma is then a no-op and the contended
			// statement is the write, which waits on the busy timeout.
			{
				const setup = new Database(dbPath);

				try {
					setup.exec("PRAGMA journal_mode = WAL;");

					for (const sql of schema) setup.exec(sql);

					setup.exec("INSERT INTO probe_writes (id) VALUES ('seed')");
				} finally {
					setup.close();
				}
			}

			holder = new Database(dbPath);
			holder.exec("BEGIN IMMEDIATE");
			holder.exec("INSERT INTO probe_writes (id) VALUES ('holder')");

			const moduleUrl = new URL(
				"../../src/eventstore-sqlite/bun-sqlite.ts",
				import.meta.url,
			).href;

			const readyNames = Array.from(
				{ length: CONCURRENT_OPENERS },
				(_, id) => `ready-${id}`,
			);

			const doneNames = Array.from(
				{ length: CONCURRENT_OPENERS },
				(_, id) => `done-${id}.json`,
			);

			for (let id = 0; id < CONCURRENT_OPENERS; id++) {
				procs.push(
					Bun.spawn([process.execPath, "-e", OPENER_SCRIPT], {
						env: {
							...process.env,
							OPENER_DIR: dir,
							OPENER_ID: String(id),
							OPENER_DB: dbPath,
							OPENER_MODULE: moduleUrl,
							OPENER_SCHEMA: JSON.stringify(schema),
						},
						stdout: "ignore",
						stderr: "pipe",
					}),
				);
			}

			expect(await waitForFiles(dir, readyNames, STARTUP_TIMEOUT_MS)).toBe(
				true,
			);
			fs.writeFileSync(path.join(dir, "go"), "go");

			const finishedBeforeRelease = await waitForFiles(
				dir,
				doneNames,
				CONTENTION_WINDOW_MS,
			);

			holder.exec("COMMIT");
			expect(await waitForFiles(dir, doneNames, FINISH_TIMEOUT_MS)).toBe(true);

			const results: OpenerResult[] = [];

			for (let id = 0; id < CONCURRENT_OPENERS; id++) {
				const donePath = path.join(dir, `done-${id}.json`);

				if (fs.existsSync(donePath)) {
					results.push(
						JSON.parse(fs.readFileSync(donePath, "utf8")) as OpenerResult,
					);
				} else {
					const proc = procs[id];
					const stderr =
						proc?.stderr != null
							? await new Response(proc.stderr as ReadableStream).text()
							: "";

					results.push({
						id,
						ok: false,
						error: `exited ${proc?.exitCode ?? "?"} without recording a result; stderr: ${stderr.trim()}`,
					});
				}
			}

			// The openers must still have been blocked when the lock was
			// released: without real contention this test would pass vacuously.
			expect(finishedBeforeRelease).toBe(false);
			const failures = results
				.filter((result) => !result.ok)
				.map((result) => `opener ${result.id}: ${result.error ?? "unknown"}`);

			expect(failures).toEqual([]);

			const check = new Database(dbPath);

			try {
				const rows = check
					.query("SELECT id FROM probe_writes")
					.all() as ReadonlyArray<{
					id: string;
				}>;

				expect(new Set(rows.map((row) => row.id))).toEqual(
					new Set([
						"seed",
						"holder",
						...Array.from({ length: CONCURRENT_OPENERS }, (_, id) => `w${id}`),
					]),
				);
				const journalMode = check.query("PRAGMA journal_mode").get() as {
					journal_mode: string;
				};

				expect(journalMode.journal_mode).toBe("wal");
			} finally {
				check.close();
			}
		} finally {
			for (const proc of procs) {
				if (proc.exitCode === null) proc.kill();

				await proc.exited;
			}

			if (holder !== undefined) {
				try {
					holder.exec("ROLLBACK");
				} catch {
					// Already committed; nothing to roll back.
				}

				holder.close();
			}

			fs.rmSync(dir, { recursive: true, force: true });
		}
	}, 120_000);

	it("creates a new file store in WAL mode with a busy timeout", () => {
		const dir = fs.mkdtempSync(
			path.join(os.tmpdir(), "framework-init-sqlite-"),
		);

		try {
			const db = initSqliteDb({
				dbPath: path.join(dir, "store.db"),
				schemaStatements: [makeEventsTableSql("events")],
			});

			try {
				const journalMode = db.query("PRAGMA journal_mode").get() as {
					journal_mode: string;
				};

				expect(journalMode.journal_mode).toBe("wal");
				const busyTimeout = db.query("PRAGMA busy_timeout").get() as {
					timeout: number;
				};

				expect(busyTimeout.timeout).toBe(10_000);
				const tables = db
					.query("SELECT name FROM sqlite_master WHERE name = 'events'")
					.all();

				expect(tables).toHaveLength(1);
			} finally {
				db.close();
			}
		} finally {
			fs.rmSync(dir, { recursive: true, force: true });
		}
	});

	it("honors busyTimeoutMs, defaulting to 10000", () => {
		const custom = initSqliteDb({
			dbPath: ":memory:",
			schemaStatements: ["CREATE TABLE t (id TEXT);"],
			busyTimeoutMs: 250,
		});

		try {
			const busyTimeout = custom.query("PRAGMA busy_timeout").get() as {
				timeout: number;
			};

			expect(busyTimeout.timeout).toBe(250);
		} finally {
			custom.close();
		}

		const fallback = initSqliteDb({ dbPath: ":memory:", schemaStatements: [] });

		try {
			const busyTimeout = fallback.query("PRAGMA busy_timeout").get() as {
				timeout: number;
			};

			expect(busyTimeout.timeout).toBe(10_000);
		} finally {
			fallback.close();
		}
	});
});
