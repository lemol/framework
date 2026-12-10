import { randomUUID } from "node:crypto";
import {
	type BatchStatement,
	type BatchStatementResult,
	type ProcessingRestricted,
	type StorageError,
	processingRestricted,
	storageError,
} from "@lemol/framework/core";
import type {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	type KeyWrap,
	type KeyWrapError,
	type SubjectForgotten,
	type SubjectKey,
	subjectKeyForgotten,
} from "@lemol/framework/privacy";
import { DateTime, Effect } from "effect";
import {
	DEFAULT_SUBJECT_RESTRICTIONS_TABLE,
	type Row,
	type SqliteSubjectKeysSchemaOptions,
	isGone,
	latestSql,
	rowOf,
	tableOf,
} from "./schema";

/** How a key made in the append path is made. */
export interface SqliteAppendKeyOptions {
	/** The new key's end; a key that already exists keeps its own. */
	readonly expiresAt?: DateTime.DateTime | undefined;
	/** Permit preparing a key for a restricted subject (GDPR Art. 18(2)). */
	readonly allowRestricted?: boolean | undefined;
}

const millisOf = (options: SqliteAppendKeyOptions): number | null =>
	options.expiresAt === undefined
		? null
		: DateTime.toEpochMillis(options.expiresAt);

const mintSql = (table: string, ignoreConflict: boolean): string =>
	`INSERT INTO ${table} (subject,version,key_id,wrapped_key,wrapped_by,created_at,expires_at) VALUES (?,1,?,?,?,?,?)${ignoreConflict ? " ON CONFLICT(subject,version) DO NOTHING" : ""}`;

/**
 * Synchronous key access for a payload transform running inside an append
 * transaction: a new subject's key is made in that transaction and rolls back
 * with it, and the row is read there, so a destroyed or expired key cannot
 * write. Unwrapping uses the `KeyWrap`'s synchronous pair; a `KeyWrap`
 * without it (a network master key) is refused here, when the access is made.
 */
export function makeSqliteKeyAccess(
	db: SqliteDatabase,
	wrap: KeyWrap,
	options: SqliteSubjectKeysSchemaOptions = {},
) {
	if (wrap.wrapSync === undefined || wrap.unwrapSync === undefined) {
		throw new Error("Synchronous SQLite requires a synchronous KeyWrap");
	}

	const wrapSync = wrap.wrapSync;
	const unwrapSync = wrap.unwrapSync;
	const table = tableOf(options.table);
	const restrictionsTable = tableOf(
		options.restrictionsTable ?? DEFAULT_SUBJECT_RESTRICTIONS_TABLE,
	);

	return {
		open(keyId: string, version: number): Uint8Array {
			const raw = db.get(
				`SELECT * FROM ${table} WHERE key_id = ? AND version = ?`,
				keyId,
				version,
			) as Row | null | undefined;

			if (raw == null) {
				throw storageError(`No subject key ${keyId} v${version}`, undefined);
			}

			const row = rowOf(raw);

			if (isGone(row, Date.now()) || row.wrappedKey === undefined) {
				throw subjectKeyForgotten(row.subject, row.destroyedAt);
			}

			return unwrapSync(row.keyId, row.version, row.wrappedKey);
		},
		/** Whose key it is: one indexed read, in the same transaction. */
		subjectOf(keyId: string, version: number): string | undefined {
			const raw = db.get(
				`SELECT subject FROM ${table} WHERE key_id = ? AND version = ?`,
				keyId,
				version,
			) as { readonly subject: string } | null | undefined;

			return raw?.subject ?? undefined;
		},
		/** Whether `subject` currently has processing restricted, in the same transaction. */
		isRestricted(subject: string): boolean {
			const raw = db.get(
				`SELECT subject FROM ${restrictionsTable} WHERE subject = ?`,
				subject,
			) as { readonly subject: string } | null | undefined;

			return raw != null;
		},
		/** Throws `SubjectForgotten` for a destroyed or expired subject. */
		keyFor(
			subject: string,
			keyOptions: SqliteAppendKeyOptions = {},
		): SubjectKey {
			const raw = db.get(latestSql(table), subject) as Row | null | undefined;

			if (raw == null) {
				const keyId = randomUUID();
				const key = crypto.getRandomValues(new Uint8Array(32));

				db.run(
					mintSql(table, false),
					subject,
					keyId,
					Buffer.from(wrapSync(keyId, 1, key)).toString("hex"),
					wrap.masterKeyId,
					new Date().toISOString(),
					millisOf(keyOptions),
				);

				return { keyId, version: 1, key };
			}

			const row = rowOf(raw);

			if (isGone(row, Date.now()) || row.wrappedKey === undefined) {
				throw subjectKeyForgotten(subject, row.destroyedAt);
			}

			return {
				keyId: row.keyId,
				version: row.version,
				key: unwrapSync(row.keyId, row.version, row.wrappedKey),
			};
		},
	};
}

/**
 * A prepared key's batch was refused because the subject's current key is no
 * longer the one prepared: a concurrent first use won the mint, or the key was
 * rotated. Prepare again.
 */
export class SqliteSubjectKeyChanged extends Error {
	readonly _tag = "SqliteSubjectKeyChanged";

	constructor(
		readonly subject: string,
		options?: { readonly cause?: unknown },
	) {
		super(`Subject key changed for ${subject}; prepare again`, options);
		this.name = "SqliteSubjectKeyChanged";
	}
}

export interface PreparedSqliteBatchKey extends SubjectKey {
	/**
	 * Put these in the append's batch, before its own statements: they make a
	 * new key, and refuse the whole batch unless the prepared key is still the
	 * subject's latest, live and unexpired, when the batch runs.
	 */
	readonly statements: ReadonlyArray<BatchStatement>;
	/**
	 * After a refused batch, says why: `SubjectForgotten` when the subject is
	 * destroyed or its key expired, `SqliteSubjectKeyChanged` when another key
	 * is now current; succeeds when the key still stands, so the refusal had
	 * another cause.
	 */
	readonly recheck: Effect.Effect<
		void,
		| SubjectForgotten
		| ProcessingRestricted
		| SqliteSubjectKeyChanged
		| StorageError
	>;
	/** Runs `statements` and `append` as one batch, explaining a refusal. */
	readonly commit: (
		append: ReadonlyArray<BatchStatement>,
	) => Effect.Effect<
		ReadonlyArray<BatchStatementResult>,
		| SubjectForgotten
		| ProcessingRestricted
		| SqliteSubjectKeyChanged
		| StorageError
	>;
}

/**
 * Opens or prepares a subject's key before an asynchronous SQLite batch (D1
 * among them), which can hold no read: the key is unwrapped here, before the
 * batch, and the returned statements must go in the append's batch, where
 * they make a new key and check the row, so a stale cache cannot write.
 */
export const prepareSqliteBatchKey = (
	db: SqliteAsyncDatabase,
	wrap: KeyWrap,
	subject: string,
	options: SqliteSubjectKeysSchemaOptions & SqliteAppendKeyOptions = {},
): Effect.Effect<
	PreparedSqliteBatchKey,
	SubjectForgotten | ProcessingRestricted | KeyWrapError | StorageError
> =>
	Effect.gen(function* () {
		const table = tableOf(options.table);
		const restrictionsTable = tableOf(
			options.restrictionsTable ?? DEFAULT_SUBJECT_RESTRICTIONS_TABLE,
		);

		const allowRestricted = options.allowRestricted === true;

		const latest = Effect.tryPromise({
			try: () => db.get<Row>(latestSql(table), subject),
			catch: (e) => storageError("Failed to read subject key", e),
		});

		const readRestriction = Effect.tryPromise({
			try: () =>
				db.get<{ readonly subject: string }>(
					`SELECT subject FROM ${restrictionsTable} WHERE subject = ?`,
					subject,
				),
			catch: (e) => storageError("Failed to read subject restriction", e),
		});

		const raw = yield* latest;

		if (raw != null) {
			const existing = rowOf(raw);

			if (isGone(existing, Date.now()) || existing.wrappedKey === undefined) {
				return yield* Effect.fail(
					subjectKeyForgotten(subject, existing.destroyedAt),
				);
			}
		}

		if (!allowRestricted && (yield* readRestriction) != null) {
			return yield* Effect.fail(processingRestricted(subject));
		}

		const statements: Array<BatchStatement> = [];
		let prepared: SubjectKey;

		if (raw == null) {
			const keyId = randomUUID();
			const key = crypto.getRandomValues(new Uint8Array(32));
			const wrapped = yield* wrap.wrap(keyId, 1, key);

			statements.push({
				sql: mintSql(table, true),
				params: [
					subject,
					keyId,
					Buffer.from(wrapped).toString("hex"),
					wrap.masterKeyId,
					new Date().toISOString(),
					millisOf(options),
				],
			});
			prepared = { keyId, version: 1, key };
		} else {
			const row = rowOf(raw);

			prepared = {
				keyId: row.keyId,
				version: row.version,
				key: yield* wrap.unwrap(row.keyId, row.version, row.wrappedKey!),
			};
		}

		// Inserting a NULL version fails the batch; it runs only when the
		// prepared key is not the latest live one. julianday keeps milliseconds
		// on SQLite older than 3.42, which lacks unixepoch('subsec').
		statements.push({
			sql: `INSERT INTO ${table} (subject,version,key_id,wrapped_key,wrapped_by,created_at) SELECT ?,NULL,'',NULL,'','' WHERE NOT EXISTS (SELECT 1 FROM ${table} WHERE subject = ? AND version = ? AND key_id = ? AND version = (SELECT MAX(version) FROM ${table} WHERE subject = ?) AND destroyed_at IS NULL AND (expires_at IS NULL OR expires_at > (julianday('now') - 2440587.5) * 86400000))`,
			params: [subject, subject, prepared.version, prepared.keyId, subject],
		});

		if (!allowRestricted) {
			statements.push({
				sql: `INSERT INTO ${restrictionsTable} (subject,restricted_at,reason,actor) SELECT NULL,'','','' WHERE EXISTS (SELECT 1 FROM ${restrictionsTable} WHERE subject = ?)`,
				params: [subject],
			});
		}

		const recheck = (cause: unknown) =>
			Effect.gen(function* () {
				const current = yield* latest;

				if (current != null) {
					const row = rowOf(current);

					if (isGone(row, Date.now())) {
						return yield* Effect.fail(
							subjectKeyForgotten(subject, row.destroyedAt),
						);
					}

					if (
						row.keyId !== prepared.keyId ||
						row.version !== prepared.version
					) {
						return yield* Effect.fail(
							new SqliteSubjectKeyChanged(subject, { cause }),
						);
					}
				}

				if (!allowRestricted && (yield* readRestriction) != null) {
					return yield* Effect.fail(processingRestricted(subject));
				}
			});

		const commit = (append: ReadonlyArray<BatchStatement>) =>
			Effect.tryPromise({
				try: () => db.batch([...statements, ...append]),
				catch: (cause) => cause,
			}).pipe(
				Effect.catch((cause) =>
					recheck(cause).pipe(
						Effect.andThen(
							Effect.fail(
								storageError("Failed to commit the append batch", cause),
							),
						),
					),
				),
			);

		return { ...prepared, statements, recheck: recheck(undefined), commit };
	});
