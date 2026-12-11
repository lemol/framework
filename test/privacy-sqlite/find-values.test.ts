import { afterAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
	makeEventPersonalTagsTableSql,
	makeEventSubjectsTableSql,
} from "@lemol/framework/eventstore-sqlite";
import { installSqliteAsyncEventRewrites } from "@lemol/framework/eventstore-sqlite/rewrite";
import { installSqliteAsyncLogSealer } from "@lemol/framework/integrity-sqlite";
import { encrypted, keptApart } from "@lemol/framework/privacy";
import {
	findSqliteAsyncValues,
	findSqliteValues,
	installSqliteAsyncErasure,
	installSqliteAsyncKeptValues,
	installSqliteAsyncSubjectAccess,
	installSqliteAsyncSubjectKeys,
	layerSqliteAsyncKeptValues,
	layerSqliteAsyncSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import { makeSqliteEventStoreSchemaSql } from "@lemol/framework/utils-sqlite";
import { Effect, Layer } from "effect";
import {
	CustomerState,
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import { SLOW } from "../support/slow";
import {
	asyncSqliteDrivers,
	closeD1,
	fullText,
	sqliteDrivers,
} from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

// Past five seconds on a slower machine than the one these were written on.
setDefaultTimeout(SLOW);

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

/**
 * Columns a table's checks fill together: a retention hold names a subject,
 * or an aggregate by its type and id. Planting in any other column of it, the
 * row names an aggregate.
 */
const together: Readonly<
	Record<string, (column: string) => ReadonlyArray<string>>
> = {
	retention_holds: (column) =>
		column === "subject" ? [] : ["aggregate_type", "aggregate_id"],
};

const companion = (target: Column, each: Column) =>
	(together[target.table]?.(target.column) ?? []).includes(each.column);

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
			((Boolean(each.required) && !each.defaulted) ||
				each.column in always ||
				companion(target, each)),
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
			const sealedName = "Ada Lovelace sealed under her key";
			const keptName = "Ada Lovelace kept apart from the log";

			try {
				const schema = makeSqliteEventStoreSchemaSql({
					snapshotTables: ["snapshots"],
				});

				const layer = Layer.mergeAll(
					layerSqliteAsyncSubjectKeys({ cacheFor: "1 hour" }),
					layerSqliteAsyncKeptValues(),
				).pipe(
					Layer.provideMerge(
						Layer.effectDiscard(
							Effect.gen(function* () {
								yield* Effect.promise(() =>
									db.batch(schema.map((sql) => ({ sql }))),
								);
								yield* installSqliteAsyncSubjectKeys();
								yield* installSqliteAsyncKeptValues();
							}),
						),
					),
					Layer.provideMerge(
						Layer.merge(Layer.succeed(SqliteAsyncDatabase, db), wrapLayer),
					),
				);

				const config = {
					...customerSource,
					tableName: "events",
					evolve: evolveCustomer,
					initial: initialCustomer,
					snapshots: {
						tableName: "snapshots",
						codec: CustomerState,
						schemaVersion: 1,
						every: 1,
					},
				} as const;

				const found = await Effect.runPromise(
					Effect.gen(function* () {
						const sealed = yield* makeAsyncSQLiteRepository({
							...config,
							protect: encrypted(),
						});

						const kept = yield* makeAsyncSQLiteRepository({
							...config,
							protect: keptApart(),
						});

						yield* sealed.save(
							"cus-sealed",
							0,
							[registered("cus-sealed", sealedName, "sealed@example.org")],
							metadata,
						);
						yield* kept.save(
							"cus-kept",
							0,
							[registered("cus-kept", keptName, "kept@example.org")],
							metadata,
						);
						yield* sealed.load("cus-sealed");
						yield* kept.load("cus-kept");

						return yield* findSqliteAsyncValues([
							sealedName,
							keptName,
							"sealed@example.org",
						]);
					}).pipe(Effect.provide(layer)),
				);

				// The rows were written, and a snapshot of each: what the scan read.
				const written = await db.all<{ readonly row: string }>(
					`SELECT 'events:' || aggregate_id AS "row" FROM events
					UNION ALL SELECT 'snapshots:' || aggregate_id FROM snapshots
					ORDER BY 1`,
				);

				expect(written.map((each) => each.row)).toEqual([
					"events:cus-kept",
					"events:cus-sealed",
					"snapshots:cus-kept",
					"snapshots:cus-sealed",
				]);

				// The value kept apart is in the values table, where it belongs, and
				// nowhere else; the sealed one is nowhere.
				expect(found.length).toBeGreaterThan(0);
				expect(
					new Set(found.map((each) => `${each.value} in ${each.table}`)),
				).toEqual(new Set([`${keptName} in personal_values`]));
			} finally {
				close();
			}
		});

		test("a stored generated column is read", async () => {
			const { db, close } = await open();

			try {
				await db.exec(
					"CREATE TABLE people (id INTEGER PRIMARY KEY, payload BLOB, name TEXT GENERATED ALWAYS AS ('Ada Lovelace generated') STORED)",
				);
				await db.exec("INSERT INTO people (id, payload) VALUES (1, x'00')");

				const found = await runAsync(
					db,
					findSqliteAsyncValues(["Ada Lovelace generated"]),
				);

				expect(found).toEqual([
					{
						value: "Ada Lovelace generated",
						table: "people",
						column: "name",
						key: { id: "1" },
					},
				]);
			} finally {
				close();
			}
		});

		test("an integer past 2^53 is read exactly", async () => {
			const { db, close } = await open();

			try {
				await db.exec(
					"CREATE TABLE counted (id INTEGER PRIMARY KEY, name TEXT)",
				);
				await db.exec(
					`INSERT INTO counted VALUES (9007199254740993, '${NEEDLE}')`,
				);

				const found = await runAsync(
					db,
					findSqliteAsyncValues([
						NEEDLE,
						"9007199254740993",
						"9007199254740992",
					]),
				);

				expect(found).toEqual([
					{
						value: "9007199254740993",
						table: "counted",
						column: "id",
						key: { id: "9007199254740993" },
					},
					{
						value: NEEDLE,
						table: "counted",
						column: "name",
						key: { id: "9007199254740993" },
					},
				]);
			} finally {
				close();
			}
		});

		// D1 refuses to create such a table: there, every `_cf_` table is its own.
		test.skipIf(name === "Cloudflare D1")(
			"a table of the application's whose name starts _cf_ is read",
			async () => {
				const { db, close } = await open();

				try {
					await db.exec(
						"CREATE TABLE _cf_customer_model (id TEXT PRIMARY KEY, name TEXT)",
					);
					await db.exec(
						`INSERT INTO _cf_customer_model VALUES ('c', '${NEEDLE}')`,
					);

					const everywhere = await runAsync(
						db,
						findSqliteAsyncValues([NEEDLE]),
					);

					const named = await runAsync(
						db,
						findSqliteAsyncValues([NEEDLE], { tables: ["_cf_customer_model"] }),
					);

					expect(everywhere.map((each) => each.table)).toEqual([
						"_cf_customer_model",
					]);
					expect(named.map((each) => each.table)).toEqual([
						"_cf_customer_model",
					]);
				} finally {
					close();
				}
			},
		);

		test("a table named but not in the database fails the scan", async () => {
			const { db, close } = await open();

			try {
				const result = await runAsync(
					db,
					Effect.result(
						findSqliteAsyncValues([NEEDLE], { tables: ["events_typo"] }),
					),
				);

				expect(result._tag).toBe("Failure");
				expect(JSON.stringify(result)).toContain("events_typo");
			} finally {
				close();
			}
		});

		test("a row without a key is named by its rowid, whatever its columns are called", async () => {
			const { db, close } = await open();

			try {
				await db.exec("CREATE TABLE heap (rowid TEXT, name TEXT)");
				await db.exec(
					`INSERT INTO heap VALUES ('wrong row address', '${NEEDLE}')`,
				);
				await db.exec(
					"CREATE TABLE hidden (rowid TEXT, _rowid_ TEXT, oid TEXT, name TEXT)",
				);
				await db.exec(`INSERT INTO hidden VALUES ('a', 'b', 'c', '${NEEDLE}')`);

				const found = await runAsync(
					db,
					findSqliteAsyncValues([NEEDLE], { tables: ["heap"] }),
				);

				expect(found.map((each) => each.key)).toEqual([{ _rowid_: "1" }]);

				const hidden = await runAsync(
					db,
					Effect.result(
						findSqliteAsyncValues([NEEDLE], { tables: ["hidden"] }),
					),
				);

				expect(hidden._tag).toBe("Failure");
				expect(JSON.stringify(hidden)).toContain("hidden");
			} finally {
				close();
			}
		});

		test("text after an embedded NUL is read", async () => {
			const { db, close } = await open();

			try {
				await db.exec("CREATE TABLE notes (id INTEGER PRIMARY KEY, note TEXT)");
				await db.exec(
					"INSERT INTO notes VALUES (1, CAST(x'00416461204C6F76656C616365' AS TEXT))",
				);

				const found = await runAsync(
					db,
					findSqliteAsyncValues(["Ada Lovelace"], { tables: ["notes"] }),
				);

				expect(found).toEqual([
					{
						value: "Ada Lovelace",
						table: "notes",
						column: "note",
						key: { id: "1" },
					},
				]);
			} finally {
				close();
			}
		});

		// D1 refuses to create them: there, they are its own, and left out.
		test.skipIf(name === "Cloudflare D1")(
			"tables of the application's named as D1's own are read off D1",
			async () => {
				const { db, close } = await open();

				try {
					await db.exec(
						"CREATE TABLE _cf_KV (key TEXT PRIMARY KEY, value TEXT)",
					);
					await db.exec(
						"CREATE TABLE _cf_METADATA (key TEXT PRIMARY KEY, value TEXT)",
					);
					await db.exec(`INSERT INTO _cf_KV VALUES ('k', '${NEEDLE}')`);
					await db.exec(`INSERT INTO _cf_METADATA VALUES ('m', '${NEEDLE}')`);

					const found = await runAsync(db, findSqliteAsyncValues([NEEDLE]));

					expect(found.map((each) => each.table)).toEqual([
						"_cf_KV",
						"_cf_METADATA",
					]);
				} finally {
					close();
				}
			},
		);

		test("a virtual table's name selects the shadow tables that hold its rows", async () => {
			const { db, close } = await open();

			try {
				const text = fullText(name);

				await db.exec(
					`CREATE VIRTUAL TABLE directory USING ${text.module}(name)`,
				);
				await db.exec(`INSERT INTO directory VALUES ('${NEEDLE}')`);
				await db.exec(
					"CREATE TABLE directory_notes (id TEXT PRIMARY KEY, note TEXT)",
				);
				await db.exec(`INSERT INTO directory_notes VALUES ('n', '${NEEDLE}')`);

				const named = await runAsync(
					db,
					findSqliteAsyncValues([NEEDLE], { tables: ["directory"] }),
				);

				const left = await runAsync(
					db,
					findSqliteAsyncValues([NEEDLE], { except: ["directory"] }),
				);

				expect(named.map((each) => [each.table, each.column])).toEqual([
					["directory_content", text.column],
				]);
				expect(left.map((each) => each.table)).toEqual(["directory_notes"]);
			} finally {
				close();
			}
		});

		test("a rowid is read exactly, through whichever of its names no column hides, case and all", async () => {
			const { db, close } = await open();

			try {
				await db.exec("CREATE TABLE heap (ROWID TEXT, note TEXT)");
				await db.exec(
					`INSERT INTO heap (_rowid_, ROWID, note) VALUES (9007199254740993, 'wrong', '${NEEDLE}')`,
				);
				await db.exec("CREATE TABLE plain (note TEXT)");
				await db.exec(
					`INSERT INTO plain (rowid, note) VALUES (9007199254740993, '${NEEDLE}')`,
				);

				const heap = await runAsync(
					db,
					findSqliteAsyncValues([NEEDLE], { tables: ["heap"] }),
				);

				const plain = await runAsync(
					db,
					findSqliteAsyncValues([NEEDLE], { tables: ["plain"] }),
				);

				expect(heap.map((each) => each.key)).toEqual([
					{ _rowid_: "9007199254740993" },
				]);
				expect(plain.map((each) => each.key)).toEqual([
					{ rowid: "9007199254740993" },
				]);
			} finally {
				close();
			}
		});

		test("a row whose primary key is NULL is named by its rowid", async () => {
			const { db, close } = await open();

			try {
				await db.exec("CREATE TABLE nullable (id TEXT PRIMARY KEY, name TEXT)");
				await db.exec(
					`INSERT INTO nullable VALUES (NULL, '${NEEDLE}'), (NULL, '${NEEDLE}'), ('null', '${NEEDLE}')`,
				);

				const found = await runAsync(
					db,
					findSqliteAsyncValues([NEEDLE], { tables: ["nullable"] }),
				);

				expect(found.map((each) => each.key)).toEqual([
					{ rowid: "1" },
					{ rowid: "2" },
					{ id: "null" },
				]);
			} finally {
				close();
			}
		});

		test("a binary key is named in hex", async () => {
			const { db, close } = await open();

			try {
				await db.exec("CREATE TABLE binkey (id BLOB PRIMARY KEY, name TEXT)");
				await db.exec(
					`INSERT INTO binkey VALUES (x'80', '${NEEDLE}'), (x'81', '${NEEDLE}')`,
				);

				const found = await runAsync(
					db,
					findSqliteAsyncValues([NEEDLE], { tables: ["binkey"] }),
				);

				expect(found.map((each) => each.key)).toEqual([
					{ id: "x'80'" },
					{ id: "x'81'" },
				]);
			} finally {
				close();
			}
		});

		test("a byte-order mark is part of the value it begins", async () => {
			const { db, close } = await open();

			try {
				await db.exec("CREATE TABLE marked (id TEXT PRIMARY KEY, name BLOB)");
				await db.exec(
					"INSERT INTO marked VALUES ('m', x'EFBBBF416461204C6F76656C616365')",
				);

				const found = await runAsync(
					db,
					findSqliteAsyncValues(["\uFEFFAda Lovelace"], { tables: ["marked"] }),
				);

				expect(found.map((each) => each.column)).toEqual(["name"]);
			} finally {
				close();
			}
		});

		test("names with dots and quotes, and a key called __proto__, are read as they are", async () => {
			const { db, close } = await open();

			try {
				await db.exec(
					`CREATE TABLE "dotted.table" ("a.b" TEXT PRIMARY KEY, "say ""hi""" TEXT)`,
				);
				await db.exec(`INSERT INTO "dotted.table" VALUES ('k.1', '${NEEDLE}')`);
				await db.exec(
					`CREATE TABLE proto ("__proto__" TEXT PRIMARY KEY, name TEXT)`,
				);
				await db.exec(`INSERT INTO proto VALUES ('p-1', '${NEEDLE}')`);

				const found = await runAsync(db, findSqliteAsyncValues([NEEDLE]));

				expect(found[0]).toEqual({
					value: NEEDLE,
					table: "dotted.table",
					column: 'say "hi"',
					key: { "a.b": "k.1" },
				});
				expect(found[1]?.table).toBe("proto");
				expect(Object.keys(found[1]?.key ?? {})).toEqual(["__proto__"]);
				expect(
					Object.getOwnPropertyDescriptor(found[1]?.key, "__proto__")?.value,
				).toBe("p-1");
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

for (const [name, open] of sqliteDrivers) {
	test(`findSqliteValues [${name}] reads the main table a temporary one shadows`, async () => {
		const handle = open();

		try {
			handle.db.exec("CREATE TABLE shadowed (id TEXT PRIMARY KEY, name TEXT)");
			handle.db.run("INSERT INTO shadowed VALUES ('s', ?)", NEEDLE);
			handle.db.exec(
				"CREATE TEMP TABLE shadowed (id TEXT PRIMARY KEY, name TEXT)",
			);

			const found = await Effect.runPromise(
				Effect.provideService(
					findSqliteValues([NEEDLE]),
					SqliteDatabase,
					handle.db,
				),
			);

			expect(found.map((each) => [each.table, each.key])).toEqual([
				["shadowed", { id: "s" }],
			]);
		} finally {
			handle.close();
		}
	});
}
