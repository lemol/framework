import { afterAll, describe, expect, test } from "bun:test";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeEventPersonalTagsTableSql,
	makeEventSubjectsTableSql,
} from "@lemol/framework/eventstore-sqlite";
import { installSqliteAsyncEventRewrites } from "@lemol/framework/eventstore-sqlite/rewrite";
import { installSqliteAsyncLogSealer } from "@lemol/framework/integrity-sqlite";
import {
	findSqliteAsyncValues,
	findSqliteValues,
	installSqliteAsyncErasure,
	installSqliteAsyncKeptValues,
	installSqliteAsyncSubjectAccess,
	installSqliteAsyncSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import { makeSqliteEventStoreSchemaSql } from "@lemol/framework/utils-sqlite";
import { Effect } from "effect";
import { customerSource } from "../support/customer";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";

afterAll(closeD1);

const NEEDLE = "Ada Lovelace of 12 Marylebone";

/** What the task names that SQLite has, by their default names. */
const named = [
	"events",
	"events_tags",
	"snapshots",
	"personal_values",
	"projection_checkpoints",
	"event_rewrites",
	"subject_access",
];

interface Column {
	readonly table: string;
	readonly column: string;
	readonly type: string;
	readonly required: boolean;
	readonly defaulted: boolean;
}

const installEverything = Effect.gen(function* () {
	const db = yield* SqliteAsyncDatabase;

	for (const statement of [
		...makeSqliteEventStoreSchemaSql({ snapshotTables: ["snapshots"] }),
		makeEventSubjectsTableSql(),
		makeEventPersonalTagsTableSql(),
	]) {
		yield* Effect.promise(() => db.exec(statement));
	}

	yield* installSqliteAsyncSubjectKeys();
	yield* installSqliteAsyncErasure({ sources: [customerSource] });
	yield* installSqliteAsyncKeptValues();
	yield* installSqliteAsyncSubjectAccess();
	yield* installSqliteAsyncEventRewrites();
	yield* installSqliteAsyncLogSealer();
}).pipe(Effect.orDie);

const columnsOf = (db: SqliteAsyncDatabase) =>
	db.all<Column>(
		`SELECT m.name AS "table", p.name AS "column", p.type AS "type",
			(p."notnull" OR p.pk > 0) AS "required", p.dflt_value IS NOT NULL AS "defaulted"
		FROM sqlite_master m, pragma_table_info(m.name) p
		WHERE m.type = 'table' AND m.name NOT LIKE 'sqlite_%' AND m.name NOT LIKE '_cf_%'
		ORDER BY m.name, p.cid`,
	);

/**
 * What a table's checks require, filled whatever the planting does: these
 * columns hold one of a few words, never a value of a subject's.
 */
const fixed: Readonly<Record<string, Readonly<Record<string, unknown>>>> = {
	events_seal_entries: { kind: "rewrite" },
	// A live key: a date when it was destroyed, which is never a subject's.
	subject_keys: { wrapped_key: new Uint8Array([0]), destroyed_at: null },
};

const filler = (type: string, n: number): unknown =>
	/INT|REAL|NUM/i.test(type)
		? n
		: /BLOB/i.test(type)
			? new Uint8Array([n % 256])
			: `filler-${n}`;

/** Plants a needle in one column of a new row, every other required column filled. */
const plant = async (
	db: SqliteAsyncDatabase,
	all: ReadonlyArray<Column>,
	target: Column,
	needle: string,
	n: number,
): Promise<string | undefined> => {
	const always = fixed[target.table] ?? {};
	const others = all.filter(
		(each) =>
			each.table === target.table &&
			each.column !== target.column &&
			((Boolean(each.required) && !each.defaulted) || each.column in always),
	);

	const names = [target, ...others].map((each) => `"${each.column}"`);
	const value = /BLOB/i.test(target.type)
		? new TextEncoder().encode(needle)
		: /JSON/i.test(target.type)
			? JSON.stringify({ value: needle })
			: needle;

	try {
		await db.batch([
			{
				sql: `INSERT INTO "${target.table}" (${names.join(", ")}) VALUES (${names.map(() => "?").join(", ")})`,
				params: [
					value,
					...others.map((each, i) =>
						each.column in always
							? always[each.column]
							: filler(each.type, n * 100 + i),
					),
				],
			},
		]);

		return undefined;
	} catch (error) {
		return String(error);
	}
};

const textual = (column: Column) =>
	!/INT|REAL|NUM|BOOL/i.test(column.type) &&
	!(column.column in (fixed[column.table] ?? {}));

const runAsync = <A, E>(
	db: SqliteAsyncDatabase,
	effect: Effect.Effect<A, E, SqliteAsyncDatabase>,
) => Effect.runPromise(Effect.provideService(effect, SqliteAsyncDatabase, db));

for (const [name, open] of asyncSqliteDrivers) {
	describe(`findSqliteAsyncValues [${name}]`, () => {
		test("a value planted in each text column of each table is found there, by name", async () => {
			const { db, close } = await open();

			try {
				await runAsync(db, installEverything);

				const all = await columnsOf(db);
				const tables = new Set(all.map((each) => each.table));

				for (const table of named) expect(tables).toContain(table);

				const targets = all.filter(textual);
				const missed: Array<string> = [];

				for (const [n, target] of targets.entries()) {
					const needle = `${NEEDLE} #${n}`;
					const refused = await plant(db, all, target, needle, n + 1);

					if (refused !== undefined) {
						missed.push(`${target.table}.${target.column}: ${refused}`);
						continue;
					}

					const found = await runAsync(db, findSqliteAsyncValues([needle]));

					const here = found.filter(
						(each) =>
							each.table === target.table && each.column === target.column,
					);

					if (here.length !== 1 || found.length !== 1) {
						missed.push(
							`${target.table}.${target.column} (${target.type}): ${JSON.stringify(found)}`,
						);
					}
				}

				expect(missed).toEqual([]);
				expect(new Set(targets.map((each) => each.table))).toEqual(tables);
			} finally {
				close();
			}
		});

		test("a row is named by its primary key, or by rowid without one", async () => {
			const { db, close } = await open();

			try {
				await db.exec(
					"CREATE TABLE customers (id TEXT PRIMARY KEY, region TEXT, name TEXT)",
				);
				await db.exec("CREATE TABLE mailing_list (email TEXT)");
				await db.batch([
					{
						sql: "INSERT INTO customers VALUES ('cus-1', 'eu', ?)",
						params: [NEEDLE],
					},
					{
						sql: "INSERT INTO mailing_list VALUES ('ada@example.org')",
						params: [],
					},
				]);

				const found = await runAsync(
					db,
					findSqliteAsyncValues([NEEDLE, "ada@example.org"]),
				);

				expect(found).toEqual([
					{
						value: NEEDLE,
						table: "customers",
						column: "name",
						key: { id: "cus-1" },
					},
					{
						value: "ada@example.org",
						table: "mailing_list",
						column: "email",
						key: { rowid: "1" },
					},
				]);

				const narrowed = await runAsync(
					db,
					findSqliteAsyncValues([NEEDLE, "ada@example.org"], {
						except: ["mailing_list"],
					}),
				);

				expect(narrowed.map((each) => each.table)).toEqual(["customers"]);
			} finally {
				close();
			}
		});

		test("a value stored only as ciphertext or a reference is not found", async () => {
			const { db, close } = await open();

			try {
				const sealed = Buffer.from(NEEDLE).toString("base64url");

				await db.exec(
					"CREATE TABLE sealed (id TEXT PRIMARY KEY, payload TEXT, bytes BLOB)",
				);
				await db.batch([
					{
						sql: "INSERT INTO sealed VALUES ('a', ?, ?)",
						params: [
							JSON.stringify({
								name: { $enc: sealed },
								ref: { $ref: "pv_01" },
							}),
							new Uint8Array(32).fill(7),
						],
					},
				]);

				expect(await runAsync(db, findSqliteAsyncValues([NEEDLE]))).toEqual([]);
			} finally {
				close();
			}
		});
	});
}

for (const [name, open] of sqliteDrivers) {
	test(`findSqliteValues [${name}] reads the synchronous database the same way`, async () => {
		const handle = open();

		try {
			handle.db.exec("CREATE TABLE customers (id TEXT PRIMARY KEY, name BLOB)");
			handle.db.run(
				"INSERT INTO customers VALUES ('cus-1', ?)",
				new TextEncoder().encode(NEEDLE),
			);

			const found = await Effect.runPromise(
				Effect.provideService(
					findSqliteValues([NEEDLE]),
					SqliteDatabase,
					handle.db,
				),
			);

			expect(found).toEqual([
				{
					value: NEEDLE,
					table: "customers",
					column: "name",
					key: { id: "cus-1" },
				},
			]);
		} finally {
			handle.close();
		}
	});
}
