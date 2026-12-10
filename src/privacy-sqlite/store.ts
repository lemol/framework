import { randomUUID } from "node:crypto";
import { type BatchStatement, storageError } from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	BatchSubjectKeys,
	KeyWrap,
	SubjectKeyStore,
	SyncSubjectKeys,
	type SubjectKeys,
	type SubjectKeysOptions,
	layerSubjectKeys,
} from "@lemol/framework/privacy";
import { Effect, Layer } from "effect";
import { makeSqliteKeyAccess, prepareSqliteBatchKey } from "./append";
import {
	DEFAULT_RETENTION_HOLDS_TABLE,
	DEFAULT_SUBJECT_RESTRICTIONS_TABLE,
	type Row,
	type SqliteSubjectKeysSchemaOptions,
	latestSql,
	rowOf,
	tableOf,
} from "./schema";

export interface SqliteSubjectKeysOptions
	extends SubjectKeysOptions, SqliteSubjectKeysSchemaOptions {}

interface Adapter {
	all: (
		sql: string,
		params: ReadonlyArray<unknown>,
	) => Promise<ReadonlyArray<Row>>;
	batch: (
		statements: ReadonlyArray<BatchStatement>,
	) => Promise<ReadonlyArray<{ readonly affectedRows: number }>>;
}

const makeStore = (
	db: Adapter,
	tableName?: string,
	restrictionsTableName?: string,
	holdsTableName?: string,
): SubjectKeyStore => {
	const table = tableOf(tableName);
	const restrictionsTable = tableOf(
		restrictionsTableName ?? DEFAULT_SUBJECT_RESTRICTIONS_TABLE,
	);

	const holdsName = holdsTableName ?? DEFAULT_RETENTION_HOLDS_TABLE;
	const holdsTable = tableOf(holdsName);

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
			read(latestSql(table), [subject]).pipe(Effect.map((r) => r[0])),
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
						after === undefined
							? `SELECT DISTINCT subject FROM ${table} ORDER BY subject LIMIT ?`
							: `SELECT DISTINCT subject FROM ${table} WHERE subject > ? ORDER BY subject LIMIT ?`,
						after === undefined ? [limit] : [after, limit],
					)
				).map((r) => r.subject),
			),
		isRestricted: (subject) =>
			attempt(
				`Failed to read the restriction of ${subject}`,
				async () =>
					(
						await db.all(
							`SELECT subject FROM ${restrictionsTable} WHERE subject = ?`,
							[subject],
						)
					).length > 0,
			),
		isHeld: (subject) =>
			attempt(`Failed to read the hold of ${subject}`, async () => {
				const tables = await db.all(
					`SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?`,
					[holdsName],
				);

				if (tables.length === 0) return false;

				return (
					(
						await db.all(
							`SELECT subject FROM ${holdsTable} WHERE subject = ?`,
							[subject],
						)
					).length > 0
				);
			}),
	};
};

export const layerSqliteSubjectKeyStore = (
	options: SqliteSubjectKeysSchemaOptions = {},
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
				options.restrictionsTable,
				options.holdsTable,
			),
		),
	);

export const layerSqliteAsyncSubjectKeyStore = (
	options: SqliteSubjectKeysSchemaOptions = {},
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
				options.restrictionsTable,
				options.holdsTable,
			),
		),
	);

export const layerSqliteSubjectKeys = (
	options: SqliteSubjectKeysOptions = {},
): Layer.Layer<
	SubjectKeys | SubjectKeyStore | SyncSubjectKeys,
	never,
	SqliteDatabase | KeyWrap
> =>
	Layer.merge(
		layerSubjectKeys(options).pipe(
			Layer.provideMerge(layerSqliteSubjectKeyStore(options)),
		),
		Layer.effect(
			SyncSubjectKeys,
			Effect.gen(function* () {
				const db = yield* SqliteDatabase;
				const wrap = yield* KeyWrap;

				return makeSqliteKeyAccess(db, wrap, options);
			}),
		),
	);

export const layerSqliteAsyncSubjectKeys = (
	options: SqliteSubjectKeysOptions = {},
): Layer.Layer<
	SubjectKeys | SubjectKeyStore | BatchSubjectKeys,
	never,
	SqliteAsyncDatabase | KeyWrap
> =>
	Layer.merge(
		layerSubjectKeys(options).pipe(
			Layer.provideMerge(layerSqliteAsyncSubjectKeyStore(options)),
		),
		Layer.effect(
			BatchSubjectKeys,
			Effect.gen(function* () {
				const db = yield* SqliteAsyncDatabase;
				const wrap = yield* KeyWrap;

				return {
					prepare: (
						subject: string,
						prepareOptions?:
							| { readonly allowRestricted?: boolean | undefined }
							| undefined,
					) =>
						prepareSqliteBatchKey(db, wrap, subject, {
							...options,
							allowRestricted: prepareOptions?.allowRestricted,
						}),
				};
			}),
		),
	);
