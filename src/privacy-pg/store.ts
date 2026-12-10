import {
	type DataError,
	storageError,
	toSafeInteger,
} from "@lemol/framework/core";
import {
	asDataError,
	quoteIdentifier,
	transactional,
} from "@lemol/framework/eventstore-pg";
import { SubjectKeyStore, type SubjectKeyRow } from "@lemol/framework/privacy";
import { Effect, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";
import {
	DEFAULT_RETENTION_HOLDS_TABLE,
	DEFAULT_SUBJECT_KEYS_TABLE,
	DEFAULT_SUBJECT_RESTRICTIONS_TABLE,
} from "./schema";

export interface PgSubjectKeyStoreOptions {
	/** The wrapped-key table; `subject_keys` by default. */
	readonly table?: string | undefined;
	/** The restricted-subjects table; `subject_restrictions` by default. */
	readonly restrictionsTable?: string | undefined;
	/** The retention holds table; `retention_holds` by default. */
	readonly holdsTable?: string | undefined;
}

/**
 * Hex, not base64: Postgres breaks base64 into lines, and a driver need not
 * know `bytea` at all when the bytes travel as text.
 */
const COLUMNS =
	"key_id, subject, version, encode(wrapped_key, 'hex') AS wrapped_key, wrapped_by, created_at, expires_at, destroyed_at";

interface KeyRow {
	readonly key_id: string;
	readonly subject: string;
	readonly version: number | bigint | string;
	readonly wrapped_key: string | null;
	readonly wrapped_by: string;
	readonly created_at: Date | string;
	readonly expires_at: Date | string | null;
	readonly destroyed_at: Date | string | null;
}

const toRow = (row: KeyRow): SubjectKeyRow => ({
	keyId: row.key_id,
	subject: row.subject,
	version: toSafeInteger(row.version, "version"),
	wrappedKey:
		row.wrapped_key === null
			? undefined
			: new Uint8Array(Buffer.from(row.wrapped_key, "hex")),
	wrappedBy: row.wrapped_by,
	createdAt: new Date(row.created_at).toISOString(),
	expiresAt:
		row.expires_at === null ? undefined : new Date(row.expires_at).getTime(),
	destroyedAt:
		row.destroyed_at === null
			? undefined
			: new Date(row.destroyed_at).toISOString(),
});

const hexOf = (bytes: Uint8Array): string => Buffer.from(bytes).toString("hex");

const isoOf = (millis: number | undefined): string | null =>
	millis === undefined ? null : new Date(millis).toISOString();

/**
 * The wrapped-key store over the `SqlClient` in context: the application's,
 * by default, so a key is made in the transaction of the append that first
 * uses it and commits with it, or not at all.
 *
 * Each subject's version 1 row decides its races. A mint inserts it, and the
 * loser of a race reads the winner's back; a destroy of a subject never seen
 * inserts it as a fence. A rotation and a destroy lock it before anything
 * else, so a new version is never written beside a destroy that missed it.
 *
 * `bySubject`, which `keyFor` reads, takes a share lock on the row it finds:
 * inside an append's transaction, a destroy waits for the append to commit,
 * and an append that comes after reads the row destroyed. A cache that still
 * holds the key can read with it, but never write.
 *
 * A destroy notifies, in its own transaction, every instance that listens
 * through `layerPgKeyDestroyNotifications`.
 */
export const makePgSubjectKeyStore = Effect.fnUntraced(function* (
	options: PgSubjectKeyStoreOptions = {},
) {
	const client = yield* SqlClient;
	const sql = client.withoutTransforms();
	const tableName = options.table ?? DEFAULT_SUBJECT_KEYS_TABLE;
	const table = sql(tableName);
	const restrictionsTable = sql(
		options.restrictionsTable ?? DEFAULT_SUBJECT_RESTRICTIONS_TABLE,
	);

	const holdsTableName = options.holdsTable ?? DEFAULT_RETENTION_HOLDS_TABLE;
	const holdsTable = sql(holdsTableName);

	const quoted = quoteIdentifier(tableName);
	const columns = sql.literal(COLUMNS);

	// A row that does not parse is a storage fault, not a defect.
	const read =
		(message: string) =>
		<R>(
			effect: Effect.Effect<ReadonlyArray<KeyRow>, SqlError, R>,
		): Effect.Effect<ReadonlyArray<SubjectKeyRow>, DataError, R> =>
			effect.pipe(
				asDataError(message),
				Effect.flatMap((rows) =>
					Effect.try({
						try: () => rows.map(toRow),
						catch: (error) => storageError(message, error),
					}),
				),
			);

	const write = (message: string) => transactional(sql, message);

	// Sent in the transaction that destroys, so a rollback tells nobody. The
	// channel is named after the table the way a query resolves it, schema
	// and all, so every instance on the same table hears the same one.
	const notify = (subject: string) => sql`
		SELECT pg_notify('fw_keys_' || md5(n.nspname || '.' || c.relname), ${subject})
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.oid = to_regclass(${quoted})
	`;

	const store: SubjectKeyStore = {
		transactionBinding: client,
		isRestricted: (subject) =>
			sql<{ readonly subject: string }>`
				SELECT subject FROM ${restrictionsTable}
				WHERE subject = ${subject}
				FOR SHARE
			`.pipe(
				asDataError(`Failed to read the restriction of ${subject}`),
				Effect.map((rows) => rows.length > 0),
			),
		isHeld: (subject) =>
			Effect.gen(function* () {
				const [present] = yield* sql<{ readonly present: boolean }>`
					SELECT to_regclass(${sql.literal(`'${quoteIdentifier(holdsTableName).replaceAll("'", "''")}'`)}) IS NOT NULL AS present
				`.pipe(asDataError(`Failed to look for the holds of ${subject}`));

				if (present?.present !== true) return false;

				return yield* sql<{ readonly subject: string }>`
					SELECT subject FROM ${holdsTable}
					WHERE subject = ${subject}
				`.pipe(
					asDataError(`Failed to read the hold of ${subject}`),
					Effect.map((rows) => rows.length > 0),
				);
			}),
		insert: (row) => {
			const insert = sql<{ readonly version: number }>`
				INSERT INTO ${table}
					(subject, version, key_id, wrapped_key, wrapped_by, created_at, expires_at)
				VALUES (
					${row.subject},
					${row.version},
					${row.keyId},
					decode(${row.wrappedKey === undefined ? null : hexOf(row.wrappedKey)}, 'hex'),
					${row.wrappedBy},
					${row.createdAt}::timestamptz,
					${isoOf(row.expiresAt)}::timestamptz
				)
				ON CONFLICT (subject, version) DO NOTHING
				RETURNING version
			`.pipe(Effect.map((rows) => rows.length > 0));

			if (row.version === 1) {
				return insert.pipe(
					asDataError(`Failed to store the key of ${row.subject}`),
				);
			}

			return write(`Failed to store the key of ${row.subject}`)(
				Effect.gen(function* () {
					const anchor = yield* sql<{ readonly destroyed: boolean }>`
						SELECT destroyed_at IS NOT NULL AS destroyed FROM ${table}
						WHERE subject = ${row.subject} AND version = 1
						FOR UPDATE
					`;

					if (anchor[0] === undefined || anchor[0].destroyed) return false;

					return yield* insert;
				}),
			);
		},
		bySubject: (subject) =>
			sql<KeyRow>`
				SELECT ${columns} FROM ${table}
				WHERE subject = ${subject}
				ORDER BY version DESC
				LIMIT 1
				FOR SHARE
			`.pipe(
				read(`Failed to read the key of ${subject}`),
				Effect.map((rows) => rows[0]),
			),
		versions: (subject) =>
			sql<KeyRow>`
				SELECT ${columns} FROM ${table}
				WHERE subject = ${subject}
				ORDER BY version
			`.pipe(read(`Failed to read the keys of ${subject}`)),
		byKeyId: (keyId, version) =>
			sql<KeyRow>`
				SELECT ${columns} FROM ${table}
				WHERE key_id = ${keyId} AND version = ${version}
			`.pipe(
				read(`Failed to read key ${keyId} v${version}`),
				Effect.map((rows) => rows[0]),
			),
		markDestroyed: (subject, destroyedAt) =>
			write(`Failed to destroy the key of ${subject}`)(
				Effect.gen(function* () {
					const fenced = yield* sql`
						INSERT INTO ${table}
							(subject, version, key_id, wrapped_key, wrapped_by, created_at, destroyed_at)
						VALUES (
							${subject},
							1,
							gen_random_uuid()::text,
							NULL,
							'',
							${destroyedAt}::timestamptz,
							${destroyedAt}::timestamptz
						)
						ON CONFLICT (subject, version) DO NOTHING
						RETURNING version
					`;

					if (fenced.length > 0) {
						yield* notify(subject);

						return true;
					}

					// Waits out a rotation or an append that holds the subject's key;
					// the update after it then sees every version they wrote.
					yield* sql`
						SELECT version FROM ${table}
						WHERE subject = ${subject} AND version = 1
						FOR UPDATE
					`;

					const destroyed = yield* sql`
						UPDATE ${table}
						SET wrapped_key = NULL, destroyed_at = ${destroyedAt}::timestamptz
						WHERE subject = ${subject} AND destroyed_at IS NULL
						RETURNING version
					`;

					if (destroyed.length === 0) return false;

					yield* notify(subject);

					return true;
				}),
			),
		expired: (nowMillis) =>
			sql<KeyRow>`
				SELECT ${columns} FROM ${table}
				WHERE destroyed_at IS NULL
					AND expires_at IS NOT NULL
					AND expires_at <= ${isoOf(nowMillis)}::timestamptz
				ORDER BY subject, version
			`.pipe(read("Failed to read the expired keys")),
		setWrapped: (keyId, version, wrapped, wrappedBy) =>
			Effect.gen(function* () {
				// A row destroyed meanwhile stays destroyed: a rewrap never
				// writes bytes back into it.
				const updated = yield* sql`
					UPDATE ${table}
					SET wrapped_key = decode(${hexOf(wrapped)}, 'hex'), wrapped_by = ${wrappedBy}
					WHERE key_id = ${keyId} AND version = ${version} AND destroyed_at IS NULL
					RETURNING version
				`;

				if (updated.length > 0) return;

				const found = yield* sql`
					SELECT version FROM ${table}
					WHERE key_id = ${keyId} AND version = ${version}
				`;

				if (found.length === 0) {
					return yield* Effect.fail(
						storageError(
							`No subject key ${keyId} v${version} to rewrap`,
							undefined,
						),
					);
				}
			}).pipe(asDataError(`Failed to rewrap key ${keyId} v${version}`)),
		subjects: (after, limit) =>
			(after === undefined
				? sql<{ readonly subject: string }>`
						SELECT DISTINCT subject FROM ${table}
						ORDER BY subject
						LIMIT ${limit}
					`
				: sql<{ readonly subject: string }>`
						SELECT DISTINCT subject FROM ${table}
						WHERE subject > ${after}
						ORDER BY subject
						LIMIT ${limit}
					`
			).pipe(
				asDataError("Failed to list the subjects with keys"),
				Effect.map((rows) => rows.map((row) => row.subject)),
			),
	};

	return store;
});

/** `makePgSubjectKeyStore` as a layer, over the `SqlClient` it is given. */
export const layerPgSubjectKeyStore = (
	options: PgSubjectKeyStoreOptions = {},
): Layer.Layer<SubjectKeyStore, never, SqlClient> =>
	Layer.effect(SubjectKeyStore, makePgSubjectKeyStore(options));
