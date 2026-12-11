import {
	afterAll,
	beforeAll,
	describe,
	expect,
	setDefaultTimeout,
	test,
} from "bun:test";
import { randomBytes } from "node:crypto";
import {
	installPgMessageSubjects,
	installPgQueues,
	installPgScheduledQueue,
} from "@lemol/framework/distributed-pg";
import {
	installPgEventStore,
	makePgRepository,
	quoteIdentifier,
} from "@lemol/framework/eventstore-pg";
import { installPgEventRewrites } from "@lemol/framework/eventstore-pg/rewrite";
import { installPgLogSealer } from "@lemol/framework/integrity-pg";
import { installPgCommandBus } from "@lemol/framework/monolith-pg";
import {
	encrypted,
	keptApart,
	layerLocalKeyWrap,
} from "@lemol/framework/privacy";
import {
	findPgValues,
	installPgErasure,
	installPgKeptValues,
	installPgSubjectAccess,
	installPgSubjectKeys,
	layerPgKeptValues,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { installPgSubscriptions } from "@lemol/framework/utils-pg";
import { Config, Effect, Layer, Redacted } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	CustomerState,
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { SLOW } from "../support/slow";

// Past five seconds on a slower machine than the one these were written on.
setDefaultTimeout(SLOW);

const NEEDLE = "Ada Lovelace of 12 Marylebone";

const wrap = layerLocalKeyWrap(
	Config.succeed(Redacted.make(randomBytes(32).toString("base64"))),
	"master",
).pipe(Layer.orDie);

/** What the task names, by the default names its tables take. */
const named = [
	"events",
	"events_tags",
	"snapshots",
	"personal_values",
	"effect_queue",
	"command_idempotency",
	"subscription_dead_letters",
	"subscription_parked_aggregates",
	"subscription_checkpoints",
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
	yield* installPgEventStore();
	yield* installPgCommandBus();
	yield* installPgSubscriptions();
	yield* installPgSubjectKeys();
	yield* installPgErasure({ sources: [customerSource] });
	yield* installPgKeptValues();
	yield* installPgSubjectAccess();
	yield* installPgQueues();
	yield* installPgMessageSubjects();
	yield* installPgScheduledQueue();
	yield* installPgEventRewrites();
	yield* installPgLogSealer();
});

const columns = Effect.gen(function* () {
	const sql = yield* SqlClient;

	return yield* sql<Column>`
		SELECT c.relname AS "table", a.attname AS "column",
			format_type(a.atttypid, a.atttypmod) AS "type",
			a.attnotnull AS "required",
			(a.atthasdef OR a.attidentity <> '' OR a.attgenerated <> '') AS "defaulted"
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
		WHERE n.nspname = current_schema() AND c.relkind = 'r'
		ORDER BY c.relname, a.attnum
	`.pipe(Effect.orDie);
});

const textual = (type: string) =>
	type === "text" ||
	type.startsWith("character") ||
	type === "jsonb" ||
	type === "json" ||
	type === "bytea" ||
	type === "text[]";

/**
 * What a table's checks require, filled whatever the planting does: these
 * columns hold one of a few words, never a value of a subject's.
 */
const fixed: Readonly<Record<string, Readonly<Record<string, string>>>> = {
	effect_queue: { state: "'pending'" },
	effect_queue_scheduled: { state: "'pending'" },
	events_seal_entries: { kind: "'rewrite'" },
	subject_keys: { wrapped_key: "'\\x00'::bytea" },
};

const plantable = (column: Column) =>
	textual(column.type) && fixed[column.table]?.[column.column] === undefined;

/** The needle, as a column of this type holds it. */
const planted = (type: string) =>
	type === "jsonb" || type === "json"
		? `to_jsonb($1::text)::${type}`
		: type === "bytea"
			? "convert_to($1::text, 'UTF8')"
			: type === "text[]"
				? "ARRAY[$1::text]"
				: "$1::text";

/** Something any row would hold, for a column the planting does not fill. */
const filler = (type: string, n: number): string => {
	if (type === "jsonb" || type === "json") return `'{}'::${type}`;

	if (type === "bytea") return "'\\x00'::bytea";

	if (type === "boolean") return "false";

	if (type === "uuid") return "gen_random_uuid()";

	if (type.startsWith("timestamp")) return "now()";

	if (type === "xid8") return "pg_current_xact_id()";

	if (type === "text[]") return "ARRAY[]::text[]";

	if (/int|numeric|real|double/.test(type)) return `${n}`;

	return `'filler-${n}'`;
};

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

/**
 * Plants a needle in one column of a new row, every other required column
 * filled. Nothing is deleted: some tables are append-only.
 */
const plant = (
	all: ReadonlyArray<Column>,
	target: Column,
	needle: string,
	n: number,
) =>
	Effect.gen(function* () {
		const sql = yield* SqlClient;
		const always = fixed[target.table] ?? {};
		const others = all.filter(
			(each) =>
				each.table === target.table &&
				each.column !== target.column &&
				((each.required && !each.defaulted) ||
					always[each.column] !== undefined ||
					companion(target, each)),
		);

		const names = [target, ...others].map((each) =>
			quoteIdentifier(each.column),
		);

		const values = [
			planted(target.type),
			...others.map(
				(each, i) => always[each.column] ?? filler(each.type, n * 100 + i),
			),
		];

		yield* sql.unsafe(
			`INSERT INTO ${quoteIdentifier(target.table)} (${names.join(", ")}) VALUES (${values.join(", ")})`,
			[needle],
		);
	}).pipe(
		Effect.as(undefined),
		Effect.catch((error) => Effect.succeed(String(error))),
	);

for (const driver of pgDrivers) {
	describe.skipIf(!pgAvailable)(`findPgValues [${driver}]`, () => {
		let fixture: PgFixture;
		let all: ReadonlyArray<Column>;

		beforeAll(async () => {
			fixture = await makePgFixture({ driver });
			await fixture.run(installEverything);
			all = await fixture.run(columns);
		});

		afterAll(() => fixture.teardown());

		test("the full install holds every table the task names", () => {
			const tables = new Set(all.map((each) => each.table));

			for (const table of named) expect(tables).toContain(table);
		});

		test("a value planted in each text column of each table is found there, by name", async () => {
			const targets = all.filter(plantable);
			const missed: Array<string> = [];

			for (const [n, target] of targets.entries()) {
				const needle = `${NEEDLE} #${n}`;
				const refused = await fixture.run(plant(all, target, needle, n + 1));

				if (refused !== undefined) {
					missed.push(`${target.table}.${target.column}: ${refused}`);
					continue;
				}

				const found = await fixture.run(findPgValues([needle]));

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
			expect(new Set(targets.map((each) => each.table))).toEqual(
				new Set(all.map((each) => each.table)),
			);
		});

		test("a row is named by its primary key, or by ctid without one", async () => {
			await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`CREATE TABLE customers (id TEXT PRIMARY KEY, region TEXT, name TEXT)`;
					yield* sql`CREATE TABLE mailing_list (email TEXT)`;
					yield* sql`INSERT INTO customers VALUES ('cus-1', 'eu', ${NEEDLE})`;
					yield* sql`INSERT INTO mailing_list VALUES ('ada@example.org')`;
				}).pipe(Effect.orDie),
			);

			const found = await fixture.run(
				findPgValues([NEEDLE, "ada@example.org"], {
					tables: ["customers", "mailing_list"],
				}),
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
					key: { ctid: "(0,1)" },
				},
			]);

			const without = await fixture.run(
				findPgValues([NEEDLE, "ada@example.org"], {
					tables: ["customers", "mailing_list"],
					except: ["mailing_list"],
				}),
			);

			expect(without.map((each) => each.table)).toEqual(["customers"]);
		});

		test("reads a table across pages, on both sides of each boundary", async () => {
			const at = [1, 1000, 1001, 2000, 2001, 2500];

			const physical = await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`CREATE TABLE many (n INTEGER PRIMARY KEY, note TEXT)`;
					yield* sql.unsafe(
						`INSERT INTO many SELECT g, CASE WHEN g IN (${at.join(", ")}) THEN $1 ELSE 'nothing' END FROM generate_series(1, 2500) g`,
						[NEEDLE],
					);

					// Where the rows are on disk, read apart from the scan.
					return yield* sql<{ readonly position: string }>`
						SELECT position::text AS position FROM (
							SELECT note, row_number() OVER (ORDER BY ctid) AS position FROM many
						) placed WHERE note = ${NEEDLE} ORDER BY position
					`;
				}).pipe(Effect.orDie),
			);

			expect(physical.map((row) => Number(row.position))).toEqual(at);

			const found = await fixture.run(
				findPgValues([NEEDLE], { tables: ["many"] }),
			);

			expect(found.map((each) => Number(each.key.n))).toEqual(at);
		});

		test("a table named but not in the schema fails the scan", async () => {
			const result = await fixture.run(
				Effect.result(findPgValues([NEEDLE], { tables: ["events_typo"] })),
			);

			expect(result._tag).toBe("Failure");
			expect(String(JSON.stringify(result))).toContain("events_typo");
		});

		test("a partitioned table is read in its partitions, once, and can be named", async () => {
			await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`CREATE TABLE partitioned (id INTEGER, name TEXT) PARTITION BY RANGE (id)`;
					yield* sql`CREATE TABLE partition_piece PARTITION OF partitioned FOR VALUES FROM (0) TO (100)`;
					yield* sql`INSERT INTO partitioned VALUES (1, ${`${NEEDLE} partitioned`})`;
				}).pipe(Effect.orDie),
			);

			const everywhere = await fixture.run(
				findPgValues([`${NEEDLE} partitioned`]),
			);

			const named = await fixture.run(
				findPgValues([`${NEEDLE} partitioned`], { tables: ["partitioned"] }),
			);

			const left = await fixture.run(
				findPgValues([`${NEEDLE} partitioned`], {
					tables: ["partitioned"],
					except: ["partition_piece"],
				}),
			);

			const piece = [
				{
					value: `${NEEDLE} partitioned`,
					table: "partition_piece",
					column: "name",
					key: { ctid: "(0,1)" },
				},
			];

			expect(everywhere).toEqual(piece);
			expect(named).toEqual(piece);
			expect(left).toEqual([]);
		});

		test("an inherited row is found once, in the table that holds it", async () => {
			await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`CREATE TABLE parent (name TEXT)`;
					yield* sql`CREATE TABLE child (extra TEXT) INHERITS (parent)`;
					yield* sql`INSERT INTO parent VALUES (${`${NEEDLE} parent`})`;
					yield* sql`INSERT INTO child VALUES (${`${NEEDLE} child`}, 'x')`;
				}).pipe(Effect.orDie),
			);

			const needles = [`${NEEDLE} parent`, `${NEEDLE} child`];
			const found = await fixture.run(findPgValues(needles));
			const named = await fixture.run(
				findPgValues(needles, { tables: ["parent"] }),
			);

			const both = [
				{
					value: `${NEEDLE} child`,
					table: "child",
					column: "name",
					key: { ctid: "(0,1)" },
				},
				{
					value: `${NEEDLE} parent`,
					table: "parent",
					column: "name",
					key: { ctid: "(0,1)" },
				},
			];

			expect(found).toEqual(both);
			expect(named).toEqual(both);
		});

		test("a materialized read model is read", async () => {
			await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql.unsafe(
						`CREATE MATERIALIZED VIEW read_model AS SELECT 'Ada Lovelace materialized'::text AS name`,
					);
				}).pipe(Effect.orDie),
			);

			const found = await fixture.run(
				findPgValues(["Ada Lovelace materialized"]),
			);

			expect(found).toEqual([
				{
					value: "Ada Lovelace materialized",
					table: "read_model",
					column: "name",
					key: { ctid: "(0,1)" },
				},
			]);
		});

		test("a temporary table of the same name hides nothing", async () => {
			await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`CREATE TABLE shadowed (name TEXT)`;
					yield* sql`INSERT INTO shadowed VALUES ('Ada Lovelace shadowed')`;
				}).pipe(Effect.orDie),
			);

			const found = await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					return yield* sql.withTransaction(
						Effect.gen(function* () {
							yield* sql`CREATE TEMP TABLE shadowed (name TEXT) ON COMMIT DROP`;

							return yield* findPgValues(["Ada Lovelace shadowed"], {
								tables: ["shadowed"],
							});
						}),
					);
				}).pipe(Effect.orDie),
			);

			expect(found.map((each) => each.table)).toEqual(["shadowed"]);
		});

		test("a scan in a transaction of the caller's leaves its jit setting as it was", async () => {
			const settings = await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const jit = Effect.map(
						sql.unsafe<{ readonly jit: string }>("SHOW jit"),
						(rows) => rows[0]?.jit,
					);

					const within = (setting: "on" | "off") =>
						sql.withTransaction(
							Effect.gen(function* () {
								yield* sql.unsafe(`SET LOCAL jit = ${setting}`);
								yield* findPgValues(["nobody"]);

								return yield* jit;
							}),
						);

					return [yield* within("on"), yield* within("off")];
				}).pipe(Effect.orDie),
			);

			expect(settings).toEqual(["on", "off"]);
		});

		test("names with dots and quotes are read as they are", async () => {
			await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql.unsafe(
						`CREATE TABLE "dotted.table" ("a.b" TEXT PRIMARY KEY, "say ""hi""" TEXT)`,
					);
					yield* sql.unsafe(
						`INSERT INTO "dotted.table" VALUES ('k.1', 'Ada Lovelace dotted')`,
					);
				}).pipe(Effect.orDie),
			);

			const found = await fixture.run(
				findPgValues(["Ada Lovelace dotted"], { tables: ["dotted.table"] }),
			);

			expect(found).toEqual([
				{
					value: "Ada Lovelace dotted",
					table: "dotted.table",
					column: 'say "hi"',
					key: { "a.b": "k.1" },
				},
			]);
		});

		test("a key is the primary key's own columns, whatever they are called", async () => {
			await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`CREATE TABLE covering (id TEXT, extra TEXT, name TEXT, PRIMARY KEY (id) INCLUDE (extra))`;
					yield* sql`INSERT INTO covering VALUES ('one', 'included', 'Ada Lovelace covered')`;
					yield* sql.unsafe(
						`CREATE TABLE proto ("__proto__" TEXT PRIMARY KEY, name TEXT)`,
					);
					yield* sql`INSERT INTO proto VALUES ('p-1', 'Ada Lovelace proto')`;
				}).pipe(Effect.orDie),
			);

			const covered = await fixture.run(
				findPgValues(["Ada Lovelace covered"], { tables: ["covering"] }),
			);

			const proto = await fixture.run(
				findPgValues(["Ada Lovelace proto"], { tables: ["proto"] }),
			);

			expect(covered.map((each) => each.key)).toEqual([{ id: "one" }]);
			expect(proto).toHaveLength(1);
			expect(Object.keys(proto[0]?.key ?? {})).toEqual(["__proto__"]);
			expect(
				Object.getOwnPropertyDescriptor(proto[0]?.key, "__proto__")?.value,
			).toBe("p-1");
		});

		test("a domain over bytea is read as bytes", async () => {
			await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`CREATE DOMAIN octets AS bytea`;
					yield* sql`CREATE DOMAIN more_octets AS octets`;
					yield* sql`CREATE TABLE binary_domain (id TEXT PRIMARY KEY, one octets, two more_octets)`;
					yield* sql`INSERT INTO binary_domain VALUES ('b', convert_to('Ada Lovelace octets', 'UTF8'), convert_to('Ada Lovelace more', 'UTF8'))`;
				}).pipe(Effect.orDie),
			);

			const found = await fixture.run(
				findPgValues(["Ada Lovelace octets", "Ada Lovelace more"], {
					tables: ["binary_domain"],
				}),
			);

			expect(found.map((each) => [each.value, each.column])).toEqual([
				["Ada Lovelace octets", "one"],
				["Ada Lovelace more", "two"],
			]);
		});

		test("a partition in another schema is read, and its parent's name selects it", async () => {
			const other = `${fixture.schema}_other`;

			try {
				await fixture.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* sql.unsafe(`CREATE SCHEMA "${other}"`);
						yield* sql`CREATE TABLE spread (id INTEGER, name TEXT) PARTITION BY RANGE (id)`;
						yield* sql.unsafe(
							`CREATE TABLE "${other}".spread_leaf PARTITION OF spread FOR VALUES FROM (0) TO (100)`,
						);
						yield* sql`INSERT INTO spread VALUES (1, ${`${NEEDLE} spread`})`;
					}).pipe(Effect.orDie),
				);

				const leaf = [
					{
						value: `${NEEDLE} spread`,
						table: `${other}.spread_leaf`,
						column: "name",
						key: { ctid: "(0,1)" },
					},
				];

				expect(await fixture.run(findPgValues([`${NEEDLE} spread`]))).toEqual(
					leaf,
				);
				expect(
					await fixture.run(
						findPgValues([`${NEEDLE} spread`], { tables: ["spread"] }),
					),
				).toEqual(leaf);
				expect(
					await fixture.run(
						findPgValues([`${NEEDLE} spread`], { except: ["spread"] }),
					),
				).toEqual([]);
			} finally {
				await fixture.run(
					Effect.flatMap(SqlClient, (sql) =>
						sql.unsafe(`DROP SCHEMA IF EXISTS "${other}" CASCADE`),
					).pipe(Effect.orDie),
				);
			}
		});

		test("a parent of the same name in another schema selects nothing here", async () => {
			const other = `${fixture.schema}_alike`;

			try {
				await fixture.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* sql.unsafe(`CREATE SCHEMA "${other}"`);
						yield* sql.unsafe(`CREATE TABLE "${other}".alike (name TEXT)`);
						yield* sql`CREATE TABLE alike (name TEXT)`;
						yield* sql.unsafe(
							`CREATE TABLE alike_kid (extra TEXT) INHERITS ("${other}".alike)`,
						);
						yield* sql`INSERT INTO alike VALUES (${`${NEEDLE} alike`})`;
						yield* sql`INSERT INTO alike_kid VALUES (${`${NEEDLE} alike`}, 'x')`;
					}).pipe(Effect.orDie),
				);

				const named = await fixture.run(
					findPgValues([`${NEEDLE} alike`], { tables: ["alike"] }),
				);

				expect(named.map((each) => each.table)).toEqual(["alike"]);
			} finally {
				await fixture.run(
					Effect.flatMap(SqlClient, (sql) =>
						sql.unsafe(`DROP SCHEMA IF EXISTS "${other}" CASCADE`),
					).pipe(Effect.orDie),
				);
			}
		});

		test("a table whose rows row-level security hides from the role fails the scan", async () => {
			await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`CREATE TABLE guarded (id INTEGER PRIMARY KEY, name TEXT)`;
					yield* sql`CREATE TABLE open_to_all (id INTEGER PRIMARY KEY, name TEXT)`;
					yield* sql`INSERT INTO guarded VALUES (1, ${`${NEEDLE} guarded`})`;
					yield* sql`INSERT INTO open_to_all VALUES (1, ${`${NEEDLE} guarded`})`;
					yield* sql`ALTER TABLE guarded ENABLE ROW LEVEL SECURITY`;
					yield* sql.unsafe(
						`GRANT USAGE ON SCHEMA "${fixture.schema}" TO pg_read_all_data`,
					);
				}).pipe(Effect.orDie),
			);

			const asReader = (tables: ReadonlyArray<string>) =>
				fixture.run(
					Effect.flatMap(SqlClient, (sql) =>
						sql.withTransaction(
							Effect.andThen(
								sql`SET LOCAL ROLE pg_read_all_data`,
								Effect.result(findPgValues([`${NEEDLE} guarded`], { tables })),
							),
						),
					).pipe(Effect.orDie),
				);

			const hidden = await asReader(["guarded"]);

			expect(hidden._tag).toBe("Failure");
			expect(JSON.stringify(hidden)).toContain("guarded");
			expect(JSON.stringify(hidden)).toContain("Row-level security");

			// The same role sees a table with no policy whole.
			const open = await asReader(["open_to_all"]);

			expect(open._tag).toBe("Success");
			expect(
				open._tag === "Success" && open.success.map((each) => each.table),
			).toEqual(["open_to_all"]);

			// The owner, whom no policy filters here, reads it whole.
			const owner = await fixture.run(
				findPgValues([`${NEEDLE} guarded`], { tables: ["guarded"] }),
			);

			expect(owner.map((each) => each.table)).toEqual(["guarded"]);
		});

		test("a binary key is named in hex", async () => {
			await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`CREATE TABLE binary_key (id bytea PRIMARY KEY, name TEXT)`;
					yield* sql`INSERT INTO binary_key VALUES (decode('80', 'hex'), ${`${NEEDLE} binary`}), (decode('81', 'hex'), ${`${NEEDLE} binary`})`;
				}).pipe(Effect.orDie),
			);

			const found = await fixture.run(
				findPgValues([`${NEEDLE} binary`], { tables: ["binary_key"] }),
			);

			expect(found.map((each) => each.key)).toEqual([
				{ id: "\\x80" },
				{ id: "\\x81" },
			]);
		});

		test("finds a value in more rows than one call's arguments can hold", async () => {
			await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`CREATE TABLE crowded (id INTEGER PRIMARY KEY, name TEXT)`;
					yield* sql`INSERT INTO crowded SELECT n, ${`${NEEDLE} crowded`} FROM generate_series(1, 750000) n`;
				}).pipe(Effect.orDie),
			);

			const found = await fixture.run(
				findPgValues([`${NEEDLE} crowded`], { tables: ["crowded"] }),
			);

			expect(found).toHaveLength(750_000);

			await fixture.run(
				Effect.flatMap(SqlClient, (sql) => sql`DROP TABLE crowded`).pipe(
					Effect.orDie,
				),
			);
		}, 60_000);

		test("a value stored only as ciphertext or a reference is not found", async () => {
			const sealedName = "Ada Lovelace sealed under her key";
			const keptName = "Ada Lovelace kept apart from the log";

			const node = await fixture.node(
				Layer.mergeAll(
					layerPgKeptValues(),
					layerPgSubjectKeys({ notifications: false }).pipe(
						Layer.provideMerge(wrap),
					),
				),
			);

			await node.run(
				Effect.gen(function* () {
					const sealed = yield* makePgRepository({
						...customerSource,
						protect: encrypted(),
						evolve: evolveCustomer,
						initial: initialCustomer,
						snapshots: { codec: CustomerState, schemaVersion: 1, every: 1 },
					});

					const kept = yield* makePgRepository({
						...customerSource,
						protect: keptApart(),
						evolve: evolveCustomer,
						initial: initialCustomer,
						snapshots: { codec: CustomerState, schemaVersion: 1, every: 1 },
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
				}).pipe(Effect.orDie),
			);

			// The rows were written, and a snapshot of each: what the scan read.
			const written = await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					return yield* sql<{ readonly table: string; readonly id: string }>`
						SELECT 'events' AS "table", aggregate_id AS id FROM events
						WHERE aggregate_id IN ('cus-sealed', 'cus-kept')
						UNION ALL
						SELECT 'snapshots', aggregate_id FROM snapshots
						WHERE aggregate_id IN ('cus-sealed', 'cus-kept')
						ORDER BY 1, 2
					`;
				}).pipe(Effect.orDie),
			);

			expect(written.map((row) => `${row.table}:${row.id}`)).toEqual([
				"events:cus-kept",
				"events:cus-sealed",
				"snapshots:cus-kept",
				"snapshots:cus-sealed",
			]);

			const found = await fixture.run(
				findPgValues([sealedName, keptName, "sealed@example.org"]),
			);

			// The value kept apart is in the values table, where it belongs, and
			// nowhere else; the sealed one is nowhere.
			expect(found.length).toBeGreaterThan(0);
			expect(
				new Set(found.map((each) => `${each.value} in ${each.table}`)),
			).toEqual(new Set([`${keptName} in personal_values`]));
		});
	});
}
