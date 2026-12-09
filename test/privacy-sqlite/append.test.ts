import { expect, it } from "bun:test";
import { KeyWrap } from "@lemol/framework/privacy";
import {
	installSqliteSubjectKeys,
	makeSqliteKeyAccess,
	prepareSqliteBatchKey,
} from "@lemol/framework/privacy-sqlite";
import { Effect } from "effect";
import { sqliteDrivers, asyncSqliteDrivers, closeD1 } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

for (const [name, open] of sqliteDrivers) {
	it(`keeps mint and append together on ${name}`, async () => {
		const handle = open();
		const wrap = await Effect.runPromise(
			Effect.provide(Effect.service(KeyWrap), wrapLayer),
		);

		await Effect.runPromise(
			installSqliteSubjectKeys().pipe(
				Effect.provideService(
					(await import("@lemol/framework/eventstore-sqlite")).SqliteDatabase,
					handle.db,
				),
			),
		);
		const keys = makeSqliteKeyAccess(handle.db, wrap);

		expect(() =>
			handle.db.transaction(() => {
				keys.keyFor("one");
				throw new Error("rollback");
			})(),
		).toThrow();
		expect(
			handle.db.get("SELECT * FROM subject_keys WHERE subject = ?", "one") ==
				null,
		).toBe(true);
		handle.db.transaction(() => {
			keys.keyFor("one");
		})();
		expect(
			handle.db.get("SELECT * FROM subject_keys WHERE subject = ?", "one"),
		).toBeDefined();
		handle.close();
	});
}

for (const [name, open] of asyncSqliteDrivers) {
	it(`guards a prepared key in the append batch on ${name}`, async () => {
		const handle = await open();
		const wrap = await Effect.runPromise(
			Effect.provide(Effect.service(KeyWrap), wrapLayer),
		);

		await handle.db.exec(
			(
				await import("@lemol/framework/privacy-sqlite")
			).makeSqliteSubjectKeysTableSql(),
		);
		const prepared = await Effect.runPromise(
			prepareSqliteBatchKey(handle.db, wrap, "one"),
		);

		await handle.db.batch(prepared.statements);
		await handle.db.batch([
			{
				sql: "UPDATE subject_keys SET wrapped_key = NULL, destroyed_at = ? WHERE subject = ?",
				params: [new Date().toISOString(), "one"],
			},
		]);
		await expect(handle.db.batch(prepared.statements)).rejects.toThrow();
		handle.close();
	});
}

import { afterAll } from "bun:test";
afterAll(closeD1);

it("rejects a network-only wrapper for synchronous access", async () => {
	const handle = sqliteDrivers[0]![1]();
	const wrap = await Effect.runPromise(
		Effect.provide(Effect.service(KeyWrap), wrapLayer),
	);

	expect(() =>
		makeSqliteKeyAccess(handle.db, {
			...wrap,
			wrapSync: undefined,
			unwrapSync: undefined,
		}),
	).toThrow();
	handle.close();
});

it("reports a forgotten subject through the synchronous and batch key paths", async () => {
	const handle = sqliteDrivers[0]![1]();
	const wrap = await Effect.runPromise(
		Effect.provide(Effect.service(KeyWrap), wrapLayer),
	);

	handle.db.exec(
		(
			await import("@lemol/framework/privacy-sqlite")
		).makeSqliteSubjectKeysTableSql(),
	);
	handle.db.run(
		"INSERT INTO subject_keys (subject, version, key_id, wrapped_by, created_at, destroyed_at) VALUES ('gone', 1, 'id', '', 'now', 'now')",
	);
	const keys = makeSqliteKeyAccess(handle.db, wrap);

	try {
		keys.keyFor("gone");
		throw new Error("expected failure");
	} catch (error) {
		expect((error as { _tag?: string })._tag).toBe("SubjectForgotten");
	}

	const tag = await Effect.runPromise(
		prepareSqliteBatchKey(handle.asyncDb, wrap, "gone").pipe(
			Effect.as("success"),
			Effect.catch((error) => Effect.succeed(error._tag)),
		),
	);

	expect(tag).toBe("SubjectForgotten");
	handle.close();
});
