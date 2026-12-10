import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import {
	installPgMessageSubjects,
	installPgQueues,
	installPgScheduledQueue,
} from "@lemol/framework/distributed-pg";
import {
	installPgEventStore,
	quoteIdentifier,
} from "@lemol/framework/eventstore-pg";
import { installPgEventRewrites } from "@lemol/framework/eventstore-pg/rewrite";
import { installPgLogSealer } from "@lemol/framework/integrity-pg";
import { installPgCommandBus } from "@lemol/framework/monolith-pg";
import {
	findPgValues,
	installPgErasure,
	installPgKeptValues,
	installPgSubjectAccess,
	installPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { installPgSubscriptions } from "@lemol/framework/utils-pg";
import { Effect } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { customerSource } from "../support/customer";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";

const NEEDLE = "Ada Lovelace of 12 Marylebone";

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
					always[each.column] !== undefined),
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

		test("reads a table across pages", async () => {
			await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`CREATE TABLE many (n INTEGER PRIMARY KEY, note TEXT)`;
					yield* sql`INSERT INTO many SELECT g, 'nothing' FROM generate_series(1, 2500) g`;
					yield* sql`UPDATE many SET note = ${NEEDLE} WHERE n IN (1, 1500, 2500)`;
				}).pipe(Effect.orDie),
			);

			const found = await fixture.run(
				findPgValues([NEEDLE], { tables: ["many"] }),
			);

			expect(found.map((each) => each.key.n).toSorted()).toEqual([
				"1",
				"1500",
				"2500",
			]);
		});

		test("a value stored only as ciphertext or a reference is not found", async () => {
			await fixture.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const sealed = Buffer.from(NEEDLE).toString("base64url");

					yield* sql`CREATE TABLE sealed (id TEXT PRIMARY KEY, payload JSONB, bytes BYTEA)`;
					yield* sql`INSERT INTO sealed VALUES ('a', ${JSON.stringify({ name: { $enc: sealed }, ref: { $ref: "pv_01" } })}::jsonb, ${new Uint8Array(32).fill(7)})`;
				}).pipe(Effect.orDie),
			);

			const found = await fixture.run(
				findPgValues([NEEDLE], { tables: ["sealed"] }),
			);

			expect(found).toEqual([]);
		});
	});
}
