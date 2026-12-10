import { type DataError, storageError } from "@lemol/framework/core";
import { Context, Effect, Layer, SynchronizedRef } from "effect";

/**
 * One row of the wrapped-key table. `wrappedKey` is undefined once the subject
 * is destroyed: `destroy` removes the bytes and keeps the row, marked, so the
 * erasure fence survives and `keyFor` fails instead of minting a new key.
 */
export interface SubjectKeyRow {
	/** Opaque random id; together with `version` it names the stored value. */
	readonly keyId: string;
	readonly subject: string;
	readonly version: number;
	readonly wrappedKey: Uint8Array | undefined;
	/** The `KeyWrap` master key that wrapped it; a rotation rewrites this. */
	readonly wrappedBy: string;
	readonly createdAt: string;
	/** Epoch millis after which the key reads as erased; absent means no end. */
	readonly expiresAt: number | undefined;
	readonly destroyedAt: string | undefined;
}

/**
 * What every wrapped-key store provides: Postgres, synchronous SQLite, D1,
 * and the in-memory one for tests. `insert` and `markDestroyed` decide their
 * races atomically — the loser of a mint reads back the winner's row, and
 * only one sweeper reports a destroy — so every store passes one suite.
 */
export interface SubjectKeyStore {
	/**
	 * Stores a minted row. Answers false when the subject's version is already
	 * there: three nodes minting at once still leave one key.
	 */
	readonly insert: (row: SubjectKeyRow) => Effect.Effect<boolean, DataError>;
	/** The subject's latest version, fence row included; undefined when unseen. */
	readonly bySubject: (
		subject: string,
	) => Effect.Effect<SubjectKeyRow | undefined, DataError>;
	/** Every version of the subject, oldest first. */
	readonly versions: (
		subject: string,
	) => Effect.Effect<ReadonlyArray<SubjectKeyRow>, DataError>;
	readonly byKeyId: (
		keyId: string,
		version: number,
	) => Effect.Effect<SubjectKeyRow | undefined, DataError>;
	/**
	 * Removes the wrapped bytes and marks every live version, writing a fence
	 * row when the subject was never seen so a later mint still fails. Answers
	 * whether anything transitioned, so concurrent sweepers destroy once.
	 */
	readonly markDestroyed: (
		subject: string,
		destroyedAt: string,
	) => Effect.Effect<boolean, DataError>;
	/** Live rows whose end has passed, for the sweeper. */
	readonly expired: (
		nowMillis: number,
	) => Effect.Effect<ReadonlyArray<SubjectKeyRow>, DataError>;
	/** Rewrites the wrapped bytes under a new master key; skips destroyed rows. */
	readonly setWrapped: (
		keyId: string,
		version: number,
		wrapped: Uint8Array,
		wrappedBy: string,
	) => Effect.Effect<void, DataError>;
	/** Distinct subjects past `after`, ordered, for batched rewraps. */
	readonly subjects: (
		after: string | undefined,
		limit: number,
	) => Effect.Effect<ReadonlyArray<string>, DataError>;
	/**
	 * Whether `subject` currently has processing restricted (GDPR Art. 18).
	 * Absent on stores that do not track restrictions.
	 */
	readonly isRestricted?:
		| ((subject: string) => Effect.Effect<boolean, DataError>)
		| undefined;
	/**
	 * Whether a retention hold currently stands over `subject`. Absent on
	 * stores that do not track holds: nothing is held there.
	 */
	readonly isHeld?:
		| ((subject: string) => Effect.Effect<boolean, DataError>)
		| undefined;
	/**
	 * The connection the store writes through, where it has one: an erasure
	 * compares it with its own, and refuses keys it cannot destroy in the
	 * transaction that appends the marker.
	 */
	readonly transactionBinding?: unknown;
}

export const SubjectKeyStore = Context.Service<SubjectKeyStore>(
	"@lemol/framework/privacy/SubjectKeyStore",
);

const latestOf = (
	rows: ReadonlyArray<SubjectKeyRow>,
): SubjectKeyRow | undefined => {
	let latest: SubjectKeyRow | undefined;

	for (const row of rows) {
		if (latest === undefined || row.version > latest.version) {
			latest = row;
		}
	}

	return latest;
};

const fenceRow = (subject: string, destroyedAt: string): SubjectKeyRow => ({
	keyId: `forgotten-${subject}`,
	subject,
	version: 0,
	wrappedKey: undefined,
	wrappedBy: "",
	createdAt: destroyedAt,
	expiresAt: undefined,
	destroyedAt,
});

const makeMemoryStore = Effect.fnUntraced(function* () {
	const rows = yield* SynchronizedRef.make(
		new Map<string, Array<SubjectKeyRow>>(),
	);

	const store: SubjectKeyStore = {
		insert: (row) =>
			SynchronizedRef.modifyEffect(rows, (all) => {
				const existing = all.get(row.subject) ?? [];

				if (existing.some((candidate) => candidate.version === row.version)) {
					return Effect.succeed([false, all] as const);
				}

				const next = new Map(all);

				next.set(row.subject, [...existing, row]);

				return Effect.succeed([true, next] as const);
			}),
		bySubject: (subject) =>
			Effect.map(SynchronizedRef.get(rows), (all) =>
				latestOf(all.get(subject) ?? []),
			),
		versions: (subject) =>
			Effect.map(SynchronizedRef.get(rows), (all) =>
				(all.get(subject) ?? []).toSorted((a, b) => a.version - b.version),
			),
		byKeyId: (keyId, version) =>
			Effect.map(SynchronizedRef.get(rows), (all) => {
				for (const candidate of all.values()) {
					const found = candidate.find(
						(row) => row.keyId === keyId && row.version === version,
					);

					if (found !== undefined) return found;
				}

				return undefined;
			}),
		markDestroyed: (subject, destroyedAt) =>
			SynchronizedRef.modifyEffect(rows, (all) => {
				const existing = all.get(subject);
				const next = new Map(all);

				if (existing === undefined || existing.length === 0) {
					next.set(subject, [fenceRow(subject, destroyedAt)]);

					return Effect.succeed([true, next] as const);
				}

				if (existing.every((row) => row.destroyedAt !== undefined)) {
					return Effect.succeed([false, all] as const);
				}

				next.set(
					subject,
					existing.map((row) =>
						row.destroyedAt === undefined
							? { ...row, wrappedKey: undefined, destroyedAt }
							: row,
					),
				);

				return Effect.succeed([true, next] as const);
			}),
		expired: (nowMillis) =>
			Effect.map(SynchronizedRef.get(rows), (all) => {
				const past: Array<SubjectKeyRow> = [];

				for (const candidate of all.values()) {
					for (const row of candidate) {
						if (
							row.wrappedKey !== undefined &&
							row.destroyedAt === undefined &&
							row.expiresAt !== undefined &&
							row.expiresAt <= nowMillis
						) {
							past.push(row);
						}
					}
				}

				return past;
			}),
		setWrapped: (keyId, version, wrapped, wrappedBy) =>
			SynchronizedRef.modifyEffect(rows, (all) => {
				const next = new Map(all);
				let found = false;

				for (const [subject, candidate] of next) {
					const index = candidate.findIndex(
						(row) => row.keyId === keyId && row.version === version,
					);

					if (index === -1) continue;

					const row = candidate[index] as SubjectKeyRow;

					next.set(subject, [
						...candidate.slice(0, index),
						{ ...row, wrappedKey: wrapped, wrappedBy },
						...candidate.slice(index + 1),
					]);
					found = true;
				}

				return found
					? Effect.succeed([undefined, next] as const)
					: Effect.fail(
							storageError(
								`No subject key ${keyId} v${version} to rewrap`,
								undefined,
							),
						);
			}),
		subjects: (after, limit) =>
			Effect.map(SynchronizedRef.get(rows), (all) =>
				[...all.keys()]
					.filter((subject) => after === undefined || subject > after)
					.toSorted()
					.slice(0, limit),
			),
	};

	return store;
});

/** Held in memory, for tests. Every instance shares it through the layer. */
export const layerMemorySubjectKeyStore: () => Layer.Layer<SubjectKeyStore> =
	() => Layer.effect(SubjectKeyStore, makeMemoryStore());
