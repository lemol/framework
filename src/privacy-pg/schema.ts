import type { DataError } from "@lemol/framework/core";
import { installSchema, quoteIdentifier } from "@lemol/framework/eventstore-pg";
import type { Effect } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";

export const DEFAULT_SUBJECT_KEYS_TABLE = "subject_keys";

export const DEFAULT_SUBJECT_RESTRICTIONS_TABLE = "subject_restrictions";

export interface PgSubjectKeysSchemaOptions {
	/** The wrapped-key table; `subject_keys` by default. */
	readonly table?: string | undefined;
	/** The restricted-subjects table; `subject_restrictions` by default. */
	readonly restrictionsTable?: string | undefined;
}

/**
 * The wrapped-key table: one row per version of a subject's key.
 *
 * Every subject's first row is version 1, its key or, for a subject destroyed
 * before it was seen, its fence. That row is what a mint and a destroy decide
 * their race on: a mint inserts it or loses to the one there, a rotation and
 * a destroy lock it first. A destroyed row keeps its place with no bytes, so
 * the subject is never minted a key again.
 */
export const makePgSubjectKeysTableSql = (
	table: string = DEFAULT_SUBJECT_KEYS_TABLE,
): ReadonlyArray<string> => {
	const quoted = quoteIdentifier(table);
	const bare = table.split(".").at(-1) ?? table;

	return [
		`CREATE TABLE IF NOT EXISTS ${quoted} (
			subject text NOT NULL,
			version integer NOT NULL CHECK (version >= 1),
			key_id text NOT NULL,
			wrapped_key bytea,
			wrapped_by text NOT NULL,
			created_at timestamptz NOT NULL,
			expires_at timestamptz,
			destroyed_at timestamptz,
			PRIMARY KEY (subject, version),
			UNIQUE (key_id, version),
			CHECK ((wrapped_key IS NULL) = (destroyed_at IS NOT NULL))
		)`,
		`CREATE INDEX IF NOT EXISTS ${quoteIdentifier(`${bare}_expiring`)}
			ON ${quoted} (expires_at)
			WHERE destroyed_at IS NULL AND expires_at IS NOT NULL`,
	];
};

/** The restricted-subjects table: one row while a subject's processing is restricted. */
export const makePgSubjectRestrictionsTableSql = (
	table: string = DEFAULT_SUBJECT_RESTRICTIONS_TABLE,
): ReadonlyArray<string> => [
	`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(table)} (
		subject text PRIMARY KEY,
		restricted_at timestamptz NOT NULL,
		reason text NOT NULL,
		actor text NOT NULL
	)`,
];

/**
 * Creates the wrapped-key and restriction tables if they are missing. Safe to
 * run on every start. Run it on the key store's own client when the keys live
 * apart.
 */
export const installPgSubjectKeys = (
	options: PgSubjectKeysSchemaOptions = {},
): Effect.Effect<void, DataError, SqlClient> =>
	installSchema([
		...makePgSubjectKeysTableSql(options.table),
		...makePgSubjectRestrictionsTableSql(options.restrictionsTable),
	]);
