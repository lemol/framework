import { afterAll, expect, it } from "bun:test";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import { KeyWrap, SubjectKeys } from "@lemol/framework/privacy";
import {
	type PreparedSqliteBatchKey,
	installSqliteAsyncSubjectKeys,
	installSqliteSubjectKeys,
	layerSqliteAsyncSubjectKeys,
	layerSqliteSubjectKeys,
	makeSqliteKeyAccess,
	prepareSqliteBatchKey,
} from "@lemol/framework/privacy-sqlite";
import { DateTime, Effect, Layer } from "effect";
import {
	type SqliteHandle,
	asyncSqliteDrivers,
	closeD1,
	sqliteDrivers,
} from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

afterAll(closeD1);

const wrapOf = () =>
	Effect.runPromise(Effect.provide(Effect.service(KeyWrap), wrapLayer));

const tagOf = <A, E>(effect: Effect.Effect<A, E>) =>
	Effect.runPromise(
		effect.pipe(
			Effect.as("success"),
			Effect.catch((error) =>
				Effect.succeed((error as { readonly _tag?: string })._tag ?? "error"),
			),
		),
	);

const thrownTag = (f: () => unknown) => {
	try {
		f();

		return "success";
	} catch (error) {
		return (error as { readonly _tag?: string })._tag ?? "error";
	}
};

/** A synchronous SQLite with the table and the `SubjectKeys` service over it. */
const openSync = async (): Promise<{
	readonly handle: SqliteHandle;
	readonly wrap: KeyWrap;
	readonly keys: <A, E>(
		f: (keys: SubjectKeys) => Effect.Effect<A, E>,
	) => Promise<A>;
}> => {
	const handle = sqliteDrivers[0]![1]();
	const db = Layer.succeed(SqliteDatabase, handle.db);

	await Effect.runPromise(installSqliteSubjectKeys().pipe(Effect.provide(db)));
	const layer = layerSqliteSubjectKeys().pipe(
		Layer.provide(Layer.merge(db, wrapLayer)),
	);

	return {
		handle,
		wrap: await wrapOf(),
		keys: (f) =>
			Effect.runPromise(
				Effect.flatMap(SubjectKeys, f).pipe(Effect.provide(layer)),
			),
	};
};

const expiresAt = (handle: SqliteHandle, subject: string) =>
	Number(
		(
			handle.db.get(
				"SELECT expires_at FROM subject_keys WHERE subject = ?",
				subject,
			) as { readonly expires_at: number | bigint }
		).expires_at,
	);

const prepare = (
	handle: SqliteHandle,
	wrap: KeyWrap,
	subject: string,
	options?: Parameters<typeof prepareSqliteBatchKey>[3],
): Promise<PreparedSqliteBatchKey> =>
	Effect.runPromise(
		prepareSqliteBatchKey(handle.asyncDb, wrap, subject, options),
	);

for (const [name, open] of sqliteDrivers) {
	it(`keeps mint and append together and opens the key again on ${name}`, async () => {
		const handle = open();
		const db = Layer.succeed(SqliteDatabase, handle.db);
		const wrap = await wrapOf();

		await Effect.runPromise(
			installSqliteSubjectKeys().pipe(Effect.provide(db)),
		);
		const access = makeSqliteKeyAccess(handle.db, wrap);

		expect(() =>
			handle.db.transaction(() => {
				access.keyFor("one");
				throw new Error("rollback");
			})(),
		).toThrow("rollback");
		expect(
			handle.db.get("SELECT * FROM subject_keys WHERE subject = ?", "one") ==
				null,
		).toBe(true);
		const minted = handle.db.transaction(() => access.keyFor("one"))();
		const again = handle.db.transaction(() => access.keyFor("one"))();
		const opened = await Effect.runPromise(
			Effect.flatMap(SubjectKeys, (keys) =>
				keys.open(minted.keyId, minted.version),
			).pipe(
				Effect.provide(
					layerSqliteSubjectKeys().pipe(
						Layer.provide(Layer.merge(db, wrapLayer)),
					),
				),
			),
		);

		expect(again).toEqual(minted);
		expect(access.open(minted.keyId, minted.version)).toEqual(minted.key);
		expect(opened).toEqual(minted.key);
		expect(thrownTag(() => access.open("missing", 1))).toBe("StorageError");
		await Effect.runPromise(
			Effect.flatMap(SubjectKeys, (keys) => keys.destroy("one")).pipe(
				Effect.provide(
					layerSqliteSubjectKeys().pipe(
						Layer.provide(Layer.merge(db, wrapLayer)),
					),
				),
			),
		);
		expect(thrownTag(() => access.open(minted.keyId, minted.version))).toBe(
			"SubjectForgotten",
		);
		handle.close();
	});
}

for (const [name, open] of asyncSqliteDrivers) {
	it(`guards a prepared key in the append batch on ${name}`, async () => {
		const handle = await open();
		const db = Layer.succeed(SqliteAsyncDatabase, handle.db);
		const wrap = await wrapOf();

		await Effect.runPromise(
			installSqliteAsyncSubjectKeys().pipe(Effect.provide(db)),
		);
		const run = <A, E>(f: (keys: SubjectKeys) => Effect.Effect<A, E>) =>
			Effect.runPromise(
				Effect.flatMap(SubjectKeys, f).pipe(
					Effect.provide(
						layerSqliteAsyncSubjectKeys().pipe(
							Layer.provide(Layer.merge(db, wrapLayer)),
						),
					),
				),
			);

		const minted = await Effect.runPromise(
			prepareSqliteBatchKey(handle.db, wrap, "one"),
		);

		await Effect.runPromise(minted.commit([]));
		const reopened = await Effect.runPromise(
			prepareSqliteBatchKey(handle.db, wrap, "one"),
		);

		expect(reopened.keyId).toBe(minted.keyId);
		expect(reopened.key).toEqual(minted.key);
		expect(await run((keys) => keys.open(minted.keyId, 1))).toEqual(minted.key);
		await Effect.runPromise(reopened.commit([]));
		await run((keys) => keys.destroy("one"));
		expect(await tagOf(reopened.commit([]))).toBe("SubjectForgotten");
		expect(await tagOf(reopened.recheck)).toBe("SubjectForgotten");
		handle.close();
	});
}

it("rejects a network-only wrapper for synchronous access", async () => {
	const handle = sqliteDrivers[0]![1]();
	const wrap = await wrapOf();

	expect(() =>
		makeSqliteKeyAccess(handle.db, {
			...wrap,
			wrapSync: undefined,
			unwrapSync: undefined,
		}),
	).toThrow("synchronous KeyWrap");
	const layer = layerSqliteSubjectKeys().pipe(
		Layer.provide(
			Layer.merge(
				Layer.succeed(SqliteDatabase, handle.db),
				Layer.succeed(KeyWrap, {
					...wrap,
					wrapSync: undefined,
					unwrapSync: undefined,
				}),
			),
		),
	);

	const exit = await Effect.runPromiseExit(
		Effect.provide(Effect.service(SubjectKeys), layer),
	);

	expect(String(exit)).toContain("synchronous KeyWrap");
	handle.close();
});

it("reports a forgotten subject through the synchronous and batch key paths", async () => {
	const { handle, wrap, keys } = await openSync();

	await keys((k) => k.destroy("gone"));

	expect(
		thrownTag(() => makeSqliteKeyAccess(handle.db, wrap).keyFor("gone")),
	).toBe("SubjectForgotten");
	expect(await tagOf(prepareSqliteBatchKey(handle.asyncDb, wrap, "gone"))).toBe(
		"SubjectForgotten",
	);
	handle.close();
});

it("tells a lost mint race apart, and the loser then opens the winner's key", async () => {
	const { handle, wrap } = await openSync();
	const first = await prepare(handle, wrap, "race");
	const loser = await prepare(handle, wrap, "race");

	await Effect.runPromise(first.commit([]));
	expect(await tagOf(loser.commit([]))).toBe("SqliteSubjectKeyChanged");
	const again = await prepare(handle, wrap, "race");

	expect(again.keyId).toBe(first.keyId);
	expect(again.key).toEqual(first.key);
	expect(makeSqliteKeyAccess(handle.db, wrap).keyFor("race")).toEqual({
		keyId: first.keyId,
		version: 1,
		key: first.key,
	});
	handle.close();
});

it("refuses a key prepared before a rotation, and both paths open the new version", async () => {
	const { handle, wrap, keys } = await openSync();
	const first = await prepare(handle, wrap, "rotated");

	await Effect.runPromise(first.commit([]));
	const next = await keys((k) => k.rotateSubject("rotated"));

	expect(next.version).toBe(2);
	expect(await tagOf(first.commit([]))).toBe("SqliteSubjectKeyChanged");
	const prepared = await prepare(handle, wrap, "rotated");
	const access = makeSqliteKeyAccess(handle.db, wrap).keyFor("rotated");

	for (const each of [prepared, access]) {
		expect(each.version).toBe(2);
		expect(each.keyId).toBe(next.keyId);
		expect(each.key).toEqual(next.key);
	}

	await Effect.runPromise(prepared.commit([]));
	handle.close();
});

it("refuses a prepared key once it expires, and reads an expired key as forgotten", async () => {
	const { handle, wrap } = await openSync();
	const end = Date.now() + 60_000;
	const live = await prepare(handle, wrap, "expiring", {
		expiresAt: DateTime.makeUnsafe(end),
	});

	await Effect.runPromise(live.commit([]));
	expect(expiresAt(handle, "expiring")).toBe(end);
	handle.db.run(
		"UPDATE subject_keys SET expires_at = ? WHERE subject = ?",
		Date.now() - 1,
		"expiring",
	);
	expect(await tagOf(live.commit([]))).toBe("SubjectForgotten");
	expect(
		await tagOf(prepareSqliteBatchKey(handle.asyncDb, wrap, "expiring")),
	).toBe("SubjectForgotten");
	expect(
		thrownTag(() => makeSqliteKeyAccess(handle.db, wrap).keyFor("expiring")),
	).toBe("SubjectForgotten");
	handle.close();
});

it("mints with an end in a synchronous transaction", async () => {
	const { handle, wrap } = await openSync();
	const end = Date.now() + 60_000;

	handle.db.transaction(() =>
		makeSqliteKeyAccess(handle.db, wrap).keyFor("dated", {
			expiresAt: DateTime.makeUnsafe(end),
		}),
	)();
	expect(expiresAt(handle, "dated")).toBe(end);
	handle.close();
});

it("passes another refusal through when the key still stands", async () => {
	const { handle, wrap } = await openSync();
	const prepared = await prepare(handle, wrap, "standing");

	expect(
		await tagOf(prepared.commit([{ sql: "INSERT INTO missing VALUES (1)" }])),
	).toBe("StorageError");
	expect(await tagOf(prepared.commit([]))).toBe("success");
	expect(await tagOf(prepared.recheck)).toBe("success");
	handle.close();
});

it("sweeps expired keys through an index", async () => {
	const { handle } = await openSync();
	const plan = handle.db.all(
		"EXPLAIN QUERY PLAN SELECT * FROM subject_keys WHERE destroyed_at IS NULL AND expires_at IS NOT NULL AND expires_at <= ? ORDER BY subject,version",
		0,
	) as ReadonlyArray<{ readonly detail: string }>;

	expect(plan.map((row) => row.detail).join("\n")).toContain(
		"subject_keys_expiring",
	);
	handle.close();
});
