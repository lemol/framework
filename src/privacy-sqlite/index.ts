import { randomUUID } from "node:crypto";
import {
	type BatchStatement,
	storageError,
	toSafeInteger,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	type KeyWrap,
	SubjectKeyStore,
	type SubjectKeyRow,
	type SubjectKeys,
	type SubjectKeysOptions,
	layerSubjectKeys,
	subjectKeyForgotten,
} from "@lemol/framework/privacy";
import { Effect, Layer } from "effect";

export interface SqliteSubjectKeysOptions extends SubjectKeysOptions {
	readonly table?: string | undefined;
}
const tableOf = (table = "subject_keys") => `"${table.replaceAll('"', '""')}"`;
export const makeSqliteSubjectKeysTableSql = (
	table?: string,
): string => `CREATE TABLE IF NOT EXISTS ${tableOf(table)} (
 subject TEXT NOT NULL, version INTEGER NOT NULL CHECK(version >= 1), key_id TEXT NOT NULL,
 wrapped_key TEXT, wrapped_by TEXT NOT NULL, created_at TEXT NOT NULL, expires_at INTEGER, destroyed_at TEXT,
 PRIMARY KEY(subject, version), UNIQUE(key_id, version), CHECK((wrapped_key IS NULL) = (destroyed_at IS NOT NULL)))`;

export const installSqliteSubjectKeys = (
	options: SqliteSubjectKeysOptions = {},
) =>
	Effect.flatMap(SqliteDatabase, (db) =>
		Effect.try({
			try: () => db.exec(makeSqliteSubjectKeysTableSql(options.table)),
			catch: (e) => storageError("Failed to install subject keys", e),
		}),
	);
export const installSqliteAsyncSubjectKeys = (
	options: SqliteSubjectKeysOptions = {},
) =>
	Effect.flatMap(SqliteAsyncDatabase, (db) =>
		Effect.tryPromise({
			try: () => db.exec(makeSqliteSubjectKeysTableSql(options.table)),
			catch: (e) => storageError("Failed to install subject keys", e),
		}),
	);

interface Row {
	subject: string;
	version: number | bigint;
	key_id: string;
	wrapped_key: string | null;
	wrapped_by: string;
	created_at: string;
	expires_at: number | bigint | null;
	destroyed_at: string | null;
}
const rowOf = (r: Row): SubjectKeyRow => ({
	subject: r.subject,
	version: toSafeInteger(r.version, "version"),
	keyId: r.key_id,
	wrappedKey:
		r.wrapped_key === null
			? undefined
			: new Uint8Array(Buffer.from(r.wrapped_key, "hex")),
	wrappedBy: r.wrapped_by,
	createdAt: r.created_at,
	expiresAt:
		r.expires_at === null
			? undefined
			: toSafeInteger(r.expires_at, "expires_at"),
	destroyedAt: r.destroyed_at ?? undefined,
});

interface Adapter {
	all: (
		sql: string,
		params: ReadonlyArray<unknown>,
	) => Promise<ReadonlyArray<Row>>;
	batch: (
		statements: ReadonlyArray<BatchStatement>,
	) => Promise<ReadonlyArray<{ readonly affectedRows: number }>>;
}
const makeStore = (db: Adapter, tableName?: string): SubjectKeyStore => {
	const table = tableOf(tableName);

	const attempt = <A>(message: string, f: () => Promise<A>) =>
		Effect.tryPromise({ try: f, catch: (e) => storageError(message, e) });

	const read = (sql: string, params: ReadonlyArray<unknown>) =>
		attempt("Failed to read subject keys", async () =>
			(await db.all(sql, params)).map(rowOf),
		);

	const batch = (statements: ReadonlyArray<BatchStatement>) =>
		attempt("Failed to write subject keys", () => db.batch(statements));

	return {
		insert: (row) =>
			batch([
				{
					sql: `INSERT INTO ${table} (subject,version,key_id,wrapped_key,wrapped_by,created_at,expires_at,destroyed_at) SELECT ?,?,?,?,?,?,?,? WHERE ? = 1 OR EXISTS (SELECT 1 FROM ${table} WHERE subject = ? AND version = 1 AND destroyed_at IS NULL) ON CONFLICT(subject,version) DO NOTHING`,
					params: [
						row.subject,
						row.version,
						row.keyId,
						row.wrappedKey === undefined
							? null
							: Buffer.from(row.wrappedKey).toString("hex"),
						row.wrappedBy,
						row.createdAt,
						row.expiresAt ?? null,
						row.destroyedAt ?? null,
						row.version,
						row.subject,
					],
				},
			]).pipe(Effect.map((r) => (r[0]?.affectedRows ?? 0) > 0)),
		bySubject: (subject) =>
			read(
				`SELECT * FROM ${table} WHERE subject = ? ORDER BY version DESC LIMIT 1`,
				[subject],
			).pipe(Effect.map((r) => r[0])),
		versions: (subject) =>
			read(`SELECT * FROM ${table} WHERE subject = ? ORDER BY version`, [
				subject,
			]),
		byKeyId: (id, version) =>
			read(`SELECT * FROM ${table} WHERE key_id = ? AND version = ?`, [
				id,
				version,
			]).pipe(Effect.map((r) => r[0])),
		markDestroyed: (subject, at) =>
			batch([
				{
					sql: `INSERT INTO ${table} (subject,version,key_id,wrapped_key,wrapped_by,created_at,destroyed_at) VALUES (?,1,?,NULL,'',?,?) ON CONFLICT(subject,version) DO NOTHING`,
					params: [subject, randomUUID(), at, at],
				},
				{
					sql: `UPDATE ${table} SET wrapped_key = NULL, destroyed_at = ? WHERE subject = ? AND destroyed_at IS NULL`,
					params: [at, subject],
				},
			]).pipe(Effect.map((r) => r.some((x) => x.affectedRows > 0))),
		expired: (now) =>
			read(
				`SELECT * FROM ${table} WHERE destroyed_at IS NULL AND expires_at IS NOT NULL AND expires_at <= ? ORDER BY subject,version`,
				[now],
			),
		setWrapped: (id, version, wrapped, by) =>
			Effect.gen(function* () {
				const result = yield* batch([
					{
						sql: `UPDATE ${table} SET wrapped_key = ?, wrapped_by = ? WHERE key_id = ? AND version = ? AND destroyed_at IS NULL`,
						params: [Buffer.from(wrapped).toString("hex"), by, id, version],
					},
				]);

				if ((result[0]?.affectedRows ?? 0) > 0) return;

				const found = yield* read(
					`SELECT * FROM ${table} WHERE key_id = ? AND version = ?`,
					[id, version],
				);

				if (found.length === 0) {
					return yield* Effect.fail(
						storageError(
							`No subject key ${id} v${version} to rewrap`,
							undefined,
						),
					);
				}
			}),
		subjects: (after, limit) =>
			attempt("Failed to list subjects", async () =>
				(
					await db.all(
						`SELECT DISTINCT subject FROM ${table} WHERE (? IS NULL OR subject > ?) ORDER BY subject LIMIT ?`,
						[after ?? null, after ?? null, limit],
					)
				).map((r) => r.subject),
			),
	};
};

export const layerSqliteSubjectKeyStore = (
	options: SqliteSubjectKeysOptions = {},
) =>
	Layer.effect(
		SubjectKeyStore,
		Effect.map(SqliteDatabase, (db) =>
			makeStore(
				{
					all: async (sql, params) =>
						db.all(sql, ...params) as ReadonlyArray<Row>,
					batch: async (statements) =>
						db.transaction(
							() =>
								statements.map((statement) => {
									db.run(statement.sql, ...(statement.params ?? []));
									const result = db.get("SELECT changes() AS changes") as {
										changes: number;
									};

									return { affectedRows: result.changes };
								}),
							"immediate",
						)(),
				},
				options.table,
			),
		),
	);
export const layerSqliteAsyncSubjectKeyStore = (
	options: SqliteSubjectKeysOptions = {},
) =>
	Layer.effect(
		SubjectKeyStore,
		Effect.map(SqliteAsyncDatabase, (db) =>
			makeStore(
				{
					all: (sql, params) => db.all<Row>(sql, ...params),
					batch: (statements) => db.batch(statements),
				},
				options.table,
			),
		),
	);
export const layerSqliteSubjectKeys = (
	options: SqliteSubjectKeysOptions = {},
): Layer.Layer<
	SubjectKeys | SubjectKeyStore,
	never,
	SqliteDatabase | KeyWrap
> =>
	layerSubjectKeys(options).pipe(
		Layer.provideMerge(layerSqliteSubjectKeyStore(options)),
	);
export const layerSqliteAsyncSubjectKeys = (
	options: SqliteSubjectKeysOptions = {},
): Layer.Layer<
	SubjectKeys | SubjectKeyStore,
	never,
	SqliteAsyncDatabase | KeyWrap
> =>
	layerSubjectKeys(options).pipe(
		Layer.provideMerge(layerSqliteAsyncSubjectKeyStore(options)),
	);

/** Synchronous key access for a payload transform running inside an append transaction. */
export function makeSqliteKeyAccess(
	db: SqliteDatabase,
	wrap: KeyWrap,
	options: SqliteSubjectKeysOptions = {},
) {
	if (wrap.wrapSync === undefined || wrap.unwrapSync === undefined) {
		throw new Error("Synchronous SQLite requires a synchronous KeyWrap");
	}

	const wrapSync = wrap.wrapSync;
	const unwrapSync = wrap.unwrapSync;
	const table = tableOf(options.table);

	return {
		keyFor(subject: string) {
			const row = db.get(
				`SELECT * FROM ${table} WHERE subject = ? ORDER BY version DESC LIMIT 1`,
				subject,
			) as Row | null | undefined;

			if (row == null) {
				const id = randomUUID();
				const key = crypto.getRandomValues(new Uint8Array(32));
				const wrapped = wrapSync(id, 1, key);

				db.run(
					`INSERT INTO ${table} (subject,version,key_id,wrapped_key,wrapped_by,created_at) VALUES (?,1,?,?,?,?)`,
					subject,
					id,
					Buffer.from(wrapped).toString("hex"),
					wrap.masterKeyId,
					new Date().toISOString(),
				);

				return { keyId: id, version: 1, key };
			}

			const found = rowOf(row);

			if (
				found.destroyedAt !== undefined ||
				found.wrappedKey === undefined ||
				(found.expiresAt !== undefined && found.expiresAt <= Date.now())
			) {
				throw subjectKeyForgotten(subject, found.destroyedAt);
			}

			return {
				keyId: found.keyId,
				version: found.version,
				key: unwrapSync(found.keyId, found.version, found.wrappedKey),
			};
		},
	};
}

/** Opens or prepares a key before a D1 batch; its statements must accompany the append. */
export const prepareSqliteBatchKey = (
	db: SqliteAsyncDatabase,
	wrap: KeyWrap,
	subject: string,
	options: SqliteSubjectKeysOptions = {},
) =>
	Effect.gen(function* () {
		const table = tableOf(options.table);
		const raw = yield* Effect.tryPromise({
			try: () =>
				db.get<Row>(
					`SELECT * FROM ${table} WHERE subject = ? ORDER BY version DESC LIMIT 1`,
					subject,
				),
			catch: (e) => storageError("Failed to read subject key", e),
		});

		let id: string;
		let version: number;
		let key: Uint8Array;
		const statements: Array<BatchStatement> = [];

		if (raw === undefined) {
			id = randomUUID();
			version = 1;
			key = crypto.getRandomValues(new Uint8Array(32));
			const wrapped = yield* wrap.wrap(id, version, key);

			statements.push({
				sql: `INSERT INTO ${table} (subject,version,key_id,wrapped_key,wrapped_by,created_at) VALUES (?,1,?,?,?,?) ON CONFLICT(subject,version) DO NOTHING`,
				params: [
					subject,
					id,
					Buffer.from(wrapped).toString("hex"),
					wrap.masterKeyId,
					new Date().toISOString(),
				],
			});
		} else {
			const found = rowOf(raw);

			if (
				found.destroyedAt !== undefined ||
				found.wrappedKey === undefined ||
				(found.expiresAt !== undefined && found.expiresAt <= Date.now())
			) {
				return yield* Effect.fail(
					subjectKeyForgotten(subject, found.destroyedAt),
				);
			}

			id = found.keyId;
			version = found.version;
			key = yield* wrap.unwrap(id, version, found.wrappedKey);
		}

		statements.push({
			sql: `INSERT INTO ${table} (subject,version,key_id,wrapped_key,wrapped_by,created_at) SELECT ?,NULL,'',NULL,'','' WHERE NOT EXISTS (SELECT 1 FROM ${table} WHERE subject = ? AND version = ? AND key_id = ? AND destroyed_at IS NULL AND (expires_at IS NULL OR expires_at > unixepoch('subsec') * 1000))`,
			params: [subject, subject, version, id],
		});

		return { keyId: id, version, key, statements };
	});
