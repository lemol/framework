import { storageError, toSafeInteger } from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import type { SubjectKeyRow } from "@lemol/framework/privacy";
import { Effect } from "effect";
import { bytesOfHex } from "#crypto";

export const DEFAULT_SUBJECT_RESTRICTIONS_TABLE = "subject_restrictions";

export const DEFAULT_RETENTION_HOLDS_TABLE = "retention_holds";

export interface SqliteSubjectKeysSchemaOptions {
	readonly table?: string | undefined;
	readonly restrictionsTable?: string | undefined;
	readonly holdsTable?: string | undefined;
}

export const tableOf = (table = "subject_keys"): string =>
	`"${table.replaceAll('"', '""')}"`;

export const makeSqliteSubjectKeysTableSql = (
	table?: string,
): string => `CREATE TABLE IF NOT EXISTS ${tableOf(table)} (
 subject TEXT NOT NULL, version INTEGER NOT NULL CHECK(version >= 1), key_id TEXT NOT NULL,
 wrapped_key TEXT, wrapped_by TEXT NOT NULL, created_at TEXT NOT NULL, expires_at INTEGER, destroyed_at TEXT,
 PRIMARY KEY(subject, version), UNIQUE(key_id, version), CHECK((wrapped_key IS NULL) = (destroyed_at IS NOT NULL)))`;

/** The sweeper's index: only live keys that have an end. */
export const makeSqliteSubjectKeysIndexSql = (table = "subject_keys"): string =>
	`CREATE INDEX IF NOT EXISTS ${tableOf(`${table}_expiring`)} ON ${tableOf(table)} (expires_at) WHERE destroyed_at IS NULL AND expires_at IS NOT NULL`;

/** The restricted-subjects table: one row while a subject's processing is restricted. */
export const makeSqliteSubjectRestrictionsTableSql = (
	table: string = DEFAULT_SUBJECT_RESTRICTIONS_TABLE,
): string =>
	`CREATE TABLE IF NOT EXISTS ${tableOf(table)} (subject TEXT PRIMARY KEY NOT NULL, restricted_at TEXT NOT NULL, reason TEXT NOT NULL, actor TEXT NOT NULL)`;

export const installSqliteSubjectKeys = (
	options: SqliteSubjectKeysSchemaOptions = {},
) =>
	Effect.flatMap(SqliteDatabase, (db) =>
		Effect.try({
			try: () => {
				db.exec(makeSqliteSubjectKeysTableSql(options.table));
				db.exec(makeSqliteSubjectKeysIndexSql(options.table));
				db.exec(
					makeSqliteSubjectRestrictionsTableSql(options.restrictionsTable),
				);
			},
			catch: (e) => storageError("Failed to install subject keys", e),
		}),
	);

export const installSqliteAsyncSubjectKeys = (
	options: SqliteSubjectKeysSchemaOptions = {},
) =>
	Effect.flatMap(SqliteAsyncDatabase, (db) =>
		Effect.tryPromise({
			try: async () => {
				await db.exec(makeSqliteSubjectKeysTableSql(options.table));
				await db.exec(makeSqliteSubjectKeysIndexSql(options.table));
				await db.exec(
					makeSqliteSubjectRestrictionsTableSql(options.restrictionsTable),
				);
			},
			catch: (e) => storageError("Failed to install subject keys", e),
		}),
	);

export interface Row {
	subject: string;
	version: number | bigint;
	key_id: string;
	wrapped_key: string | null;
	wrapped_by: string;
	created_at: string;
	expires_at: number | bigint | null;
	destroyed_at: string | null;
}

export const rowOf = (r: Row): SubjectKeyRow => ({
	subject: r.subject,
	version: toSafeInteger(r.version, "version"),
	keyId: r.key_id,
	wrappedKey: r.wrapped_key === null ? undefined : bytesOfHex(r.wrapped_key),
	wrappedBy: r.wrapped_by,
	createdAt: r.created_at,
	expiresAt:
		r.expires_at === null
			? undefined
			: toSafeInteger(r.expires_at, "expires_at"),
	destroyedAt: r.destroyed_at ?? undefined,
});

export const latestSql = (table: string): string =>
	`SELECT * FROM ${table} WHERE subject = ? ORDER BY version DESC LIMIT 1`;

/** A key past its end reads as erased, like a destroyed one. */
export const isGone = (row: SubjectKeyRow, nowMillis: number): boolean =>
	row.destroyedAt !== undefined ||
	row.wrappedKey === undefined ||
	(row.expiresAt !== undefined && row.expiresAt <= nowMillis);
