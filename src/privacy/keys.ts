import { randomBytes, randomUUID } from "node:crypto";
import {
	type BatchStatement,
	type DataError,
	type ProcessingRestricted,
	storageError,
} from "@lemol/framework/core";
import {
	Clock,
	Context,
	DateTime,
	Duration,
	Effect,
	Layer,
	PubSub,
	type Scope,
	SynchronizedRef,
} from "effect";
import { KeyWrap, KeyWrapError } from "./keywrap";
import { SubjectKeyStore, type SubjectKeyRow } from "./store";

/**
 * The subject's key is destroyed: its bytes are gone and minting a new one
 * would resurrect the data. It carries the same `_tag` as core's
 * `SubjectForgotten`, so the payload transform and projections recognize the
 * erasure fence without importing this module back.
 */
export interface SubjectForgotten {
	readonly _tag: "SubjectForgotten";
	readonly subject: string;
	readonly destroyedAt: string | undefined;
}

export const subjectKeyForgotten = (
	subject: string,
	destroyedAt?: string | undefined,
): SubjectForgotten => ({
	_tag: "SubjectForgotten",
	subject,
	destroyedAt,
});

/** An unwrapped subject key, named the way stored values name it. */
export interface SubjectKey {
	readonly keyId: string;
	readonly version: number;
	readonly key: Uint8Array;
}

export type SubjectKeyStatus =
	| {
			readonly state: "active";
			readonly keyId: string;
			readonly version: number;
			readonly expiresAt: number | undefined;
	  }
	| { readonly state: "destroyed"; readonly destroyedAt: string }
	| { readonly state: "unknown"; readonly subject: string };

export interface SubjectKeys {
	/**
	 * Finds the subject's current key, minting it in `insert` when unseen. A
	 * lost mint race reads back the winner's row, so concurrent callers agree.
	 * Fails with `SubjectForgotten` once the subject is destroyed — never a
	 * new key — and lazily destroys keys past their end, unless a hold
	 * stands: the key stays usable and the read never fails for it.
	 */
	readonly keyFor: (
		subject: string,
		options?:
			| { readonly expiresAt?: DateTime.DateTime | undefined }
			| undefined,
	) => Effect.Effect<SubjectKey, SubjectForgotten | KeyWrapError | DataError>;
	/** Finds the key a stored value names; expired and destroyed read erased. */
	readonly open: (
		keyId: string,
		version: number,
	) => Effect.Effect<Uint8Array, SubjectForgotten | KeyWrapError | DataError>;
	/**
	 * Whose key `open` just opened, from what it holds in memory: the subject
	 * an access record names. Undefined when it holds nothing for the key;
	 * a record then names the subject the current declarations give the
	 * field. `open` is still what a read goes through, so a service that
	 * wraps it keeps every read.
	 */
	readonly subjectOf?:
		| ((keyId: string, version: number) => Effect.Effect<string | undefined>)
		| undefined;
	/**
	 * Removes the wrapped bytes at once, in the transaction that asks — there
	 * is no undo and no wait — and tells every instance to drop its copy.
	 * Unknown subjects gain a fence row, so a later mint still fails.
	 */
	readonly destroy: (subject: string) => Effect.Effect<void, DataError>;
	/**
	 * Drops the subject's key from this instance's cache and tells every
	 * instance to drop theirs, writing nothing: for a destroy that statements
	 * of its own already committed, as a SQLite `forget` does.
	 */
	readonly evict: (subject: string) => Effect.Effect<void>;
	readonly status: (
		subject: string,
	) => Effect.Effect<SubjectKeyStatus, DataError>;
	/** Mints the next version; stored values keep naming the one that wrote them. */
	readonly rotateSubject: (
		subject: string,
	) => Effect.Effect<SubjectKey, SubjectForgotten | KeyWrapError | DataError>;
	/**
	 * Destroys every key past its end; concurrent sweepers destroy once. A
	 * hold stops a key's expiry: the destroy waits for the release.
	 */
	readonly sweepExpired: (
		now?: DateTime.DateTime | undefined,
	) => Effect.Effect<{ readonly destroyed: number }, DataError>;
	/** Whether `subject` currently has processing restricted (GDPR Art. 18). */
	readonly isRestricted?:
		| ((subject: string) => Effect.Effect<boolean, DataError>)
		| undefined;
}

export const SubjectKeys = Context.Service<SubjectKeys>(
	"@lemol/framework/privacy/SubjectKeys",
);

/** Synchronous key access for transforms inside a SQLite transaction. */
export interface SyncSubjectKeys {
	readonly keyFor: (subject: string) => SubjectKey;
	readonly open: (keyId: string, version: number) => Uint8Array;
	/** Whose key it is; see `SubjectKeys.subjectOf`. */
	readonly subjectOf?:
		| ((keyId: string, version: number) => string | undefined)
		| undefined;
	/** Whether `subject` currently has processing restricted (GDPR Art. 18). */
	readonly isRestricted?: ((subject: string) => boolean) | undefined;
}

export const SyncSubjectKeys = Context.Service<SyncSubjectKeys>(
	"@lemol/framework/privacy/SyncSubjectKeys",
);

/** A subject key prepared before an atomic batch, with statements that mint and guard it. */
export interface PreparedBatchKey extends SubjectKey {
	readonly statements: ReadonlyArray<BatchStatement>;
}

/** Batch key access for transforms on an asynchronous SQLite store (D1 among them). */
export interface BatchSubjectKeys {
	readonly prepare: (
		subject: string,
		options?: { readonly allowRestricted?: boolean | undefined } | undefined,
	) => Effect.Effect<
		PreparedBatchKey,
		SubjectForgotten | ProcessingRestricted | KeyWrapError | DataError
	>;
}

export const BatchSubjectKeys = Context.Service<BatchSubjectKeys>(
	"@lemol/framework/privacy/BatchSubjectKeys",
);

/**
 * How a destroy reaches every instance at once. On Postgres this is
 * LISTEN/NOTIFY over the key table; elsewhere the cache bound is the whole of
 * the delay. The default here notifies nobody, which leaves the bound alone.
 */
export interface KeyDestroyNotifications {
	/**
	 * Tells every instance that the subject's key is destroyed. Run in the
	 * transaction that destroys it, where there is one, so a destroy that
	 * rolls back tells nobody.
	 */
	readonly notify: (subject: string) => Effect.Effect<void>;
	/**
	 * Hears destroys, in the background, for as long as the scope lives.
	 * `onReset` runs whenever some may have gone unheard — a listener that
	 * (re)connects — and the subscriber then forgets everything it holds.
	 */
	readonly subscribe: (
		onDestroy: (subject: string) => Effect.Effect<void>,
		onReset?: Effect.Effect<void> | undefined,
	) => Effect.Effect<void, never, Scope.Scope>;
}

export const KeyDestroyNotifications =
	Context.Reference<KeyDestroyNotifications>(
		"@lemol/framework/privacy/KeyDestroyNotifications",
		{
			defaultValue: () => ({
				notify: () => Effect.void,
				subscribe: () => Effect.void,
			}),
		},
	);

/** In-process fan-out, for tests and single instances. */
export const layerLocalDestroyNotifications: () => Layer.Layer<
	never,
	never,
	never
> = () =>
	Layer.effect(
		KeyDestroyNotifications,
		Effect.gen(function* () {
			const hub = yield* PubSub.unbounded<string>();

			const notifications: KeyDestroyNotifications = {
				notify: (subject) => PubSub.publish(hub, subject).pipe(Effect.asVoid),
				subscribe: (onDestroy) =>
					Effect.gen(function* () {
						const subscription = yield* PubSub.subscribe(hub);

						yield* PubSub.take(subscription).pipe(
							Effect.flatMap(onDestroy),
							Effect.forever,
							Effect.forkScoped,
						);
					}),
			};

			return notifications;
		}),
	);

interface CacheEntry {
	readonly subject: string;
	readonly key: Uint8Array;
	readonly cachedUntil: number;
}

const cacheKeyOf = (keyId: string, version: number): string =>
	`${keyId}:v${version}`;

export interface SubjectKeysOptions {
	/** How long an unwrapped key is held in memory; a destroy clears it sooner. */
	readonly cacheFor?: Duration.Input | undefined;
}

export const layerSubjectKeys = (
	options?: SubjectKeysOptions | undefined,
): Layer.Layer<SubjectKeys, never, SubjectKeyStore | KeyWrap> =>
	Layer.effect(
		SubjectKeys,
		Effect.gen(function* () {
			const store = yield* SubjectKeyStore;
			const wrap = yield* KeyWrap;
			const notifications = yield* KeyDestroyNotifications;

			const ttlMillis = Duration.toMillis(
				Duration.fromInputUnsafe(options?.cacheFor ?? { minutes: 5 }),
			);

			const cache = yield* SynchronizedRef.make(new Map<string, CacheEntry>());

			const dropSubject = (subject: string): Effect.Effect<void> =>
				SynchronizedRef.update(cache, (entries) => {
					const next = new Map(entries);

					for (const [key, entry] of next) {
						if (entry.subject === subject) next.delete(key);
					}

					return next;
				});

			const dropAll = SynchronizedRef.set(cache, new Map<string, CacheEntry>());

			yield* notifications.subscribe(dropSubject, dropAll);

			const remember = (
				row: SubjectKeyRow,
				key: Uint8Array,
			): Effect.Effect<void> =>
				Effect.flatMap(Clock.currentTimeMillis, (now) =>
					SynchronizedRef.update(cache, (entries) =>
						new Map(entries).set(cacheKeyOf(row.keyId, row.version), {
							subject: row.subject,
							key,
							cachedUntil: now + ttlMillis,
						}),
					),
				);

			const cached = (
				row: SubjectKeyRow,
			): Effect.Effect<Uint8Array | undefined> =>
				Effect.flatMap(
					Effect.zip(SynchronizedRef.get(cache), Clock.currentTimeMillis),
					([entries, now]) => {
						const entry = entries.get(cacheKeyOf(row.keyId, row.version));

						if (entry === undefined || entry.cachedUntil <= now) {
							return Effect.succeed(undefined);
						}

						return Effect.succeed(entry.key);
					},
				);

			const forgottenOf = (row: SubjectKeyRow): SubjectForgotten =>
				subjectKeyForgotten(row.subject, row.destroyedAt);

			const useLiveRow = (
				row: SubjectKeyRow,
			): Effect.Effect<
				SubjectKey,
				SubjectForgotten | KeyWrapError | DataError
			> =>
				Effect.gen(function* () {
					if (row.destroyedAt !== undefined || row.wrappedKey === undefined) {
						return yield* Effect.fail(forgottenOf(row));
					}

					const hit = yield* cached(row);

					if (hit !== undefined) {
						return { keyId: row.keyId, version: row.version, key: hit };
					}

					const key = yield* wrap.unwrap(
						row.keyId,
						row.version,
						row.wrappedKey,
					);

					yield* remember(row, key);

					return { keyId: row.keyId, version: row.version, key };
				});

			const isHeld =
				store.isHeld === undefined
					? (_subject: string) => Effect.succeed(false)
					: store.isHeld;

			// A hold stops a key's expiry: the destroy is skipped while one
			// stands, the key stays usable, and the read never fails for it.
			const expireRow = (
				row: SubjectKeyRow,
				nowMillis: number,
			): Effect.Effect<
				SubjectKey,
				SubjectForgotten | KeyWrapError | DataError
			> =>
				Effect.gen(function* () {
					if (yield* isHeld(row.subject)) {
						return yield* useLiveRow(row);
					}

					yield* store.markDestroyed(
						row.subject,
						DateTime.formatIso(DateTime.makeUnsafe(nowMillis)),
					);

					yield* dropSubject(row.subject);

					return yield* Effect.fail(forgottenOf(row));
				});

			const mint = (
				subject: string,
				version: number,
				expiresAt: number | undefined,
			): Effect.Effect<
				SubjectKey,
				SubjectForgotten | KeyWrapError | DataError
			> =>
				Effect.gen(function* () {
					const keyId = randomUUID();
					const key = randomBytes(32);
					const now = DateTime.nowUnsafe();

					const wrapped = yield* wrap.wrap(keyId, version, key);

					const inserted = yield* store.insert({
						keyId,
						subject,
						version,
						wrappedKey: wrapped,
						wrappedBy: wrap.masterKeyId,
						createdAt: DateTime.formatIso(now),
						expiresAt,
						destroyedAt: undefined,
					});

					if (!inserted) {
						const winner = yield* store.bySubject(subject);

						if (winner === undefined) {
							return yield* Effect.fail(
								storageError(
									`Lost the key mint race for ${subject} with no winner`,
									undefined,
								),
							);
						}

						return yield* useLiveRow(winner);
					}

					yield* remember(
						{
							keyId,
							subject,
							version,
							wrappedKey: wrapped,
							wrappedBy: wrap.masterKeyId,
							createdAt: DateTime.formatIso(now),
							expiresAt,
							destroyedAt: undefined,
						},
						key,
					);

					return { keyId, version, key: new Uint8Array(key) };
				});

			const keyFor: SubjectKeys["keyFor"] = (subject, keyOptions) =>
				Effect.gen(function* () {
					const nowMillis = yield* Clock.currentTimeMillis;
					const row = yield* store.bySubject(subject);

					if (row === undefined) {
						return yield* mint(
							subject,
							1,
							keyOptions?.expiresAt === undefined
								? undefined
								: DateTime.toEpochMillis(keyOptions.expiresAt),
						);
					}

					if (row.destroyedAt !== undefined) {
						return yield* Effect.fail(forgottenOf(row));
					}

					if (row.expiresAt !== undefined && row.expiresAt <= nowMillis) {
						return yield* expireRow(row, nowMillis);
					}

					return yield* useLiveRow(row);
				});

			const open: SubjectKeys["open"] = (keyId, version) =>
				Effect.gen(function* () {
					const nowMillis = yield* Clock.currentTimeMillis;
					const row = yield* store.byKeyId(keyId, version);

					if (row === undefined) {
						return yield* Effect.fail(
							storageError(`No subject key ${keyId} v${version}`, undefined),
						);
					}

					if (row.destroyedAt !== undefined || row.wrappedKey === undefined) {
						return yield* Effect.fail(forgottenOf(row));
					}

					// A hold keeps an expired key readable: it is neither
					// destroyed nor refused while the hold stands.
					if (
						row.expiresAt !== undefined &&
						row.expiresAt <= nowMillis &&
						!(yield* isHeld(row.subject))
					) {
						yield* expireRow(row, nowMillis);

						return yield* Effect.fail(forgottenOf(row));
					}

					const hit = yield* cached(row);

					if (hit !== undefined) return hit;

					const key = yield* wrap.unwrap(
						row.keyId,
						row.version,
						row.wrappedKey,
					);

					yield* remember(row, key);

					return key;
				});

			// Every key `open` hands back is in the cache, expired or not, until
			// a destroy drops it.
			const subjectOf: NonNullable<SubjectKeys["subjectOf"]> = (
				keyId,
				version,
			) =>
				Effect.map(
					SynchronizedRef.get(cache),
					(entries) => entries.get(cacheKeyOf(keyId, version))?.subject,
				);

			const destroy: SubjectKeys["destroy"] = (subject) =>
				Effect.gen(function* () {
					const now = DateTime.nowUnsafe();

					yield* store.markDestroyed(subject, DateTime.formatIso(now));
					yield* dropSubject(subject);
					yield* notifications.notify(subject);
				});

			const status: SubjectKeys["status"] = (subject) =>
				Effect.map(store.bySubject(subject), (row) => {
					if (row === undefined) return { state: "unknown", subject } as const;

					if (row.destroyedAt !== undefined) {
						return {
							state: "destroyed",
							destroyedAt: row.destroyedAt,
						} as const;
					}

					return {
						state: "active",
						keyId: row.keyId,
						version: row.version,
						expiresAt: row.expiresAt,
					} as const;
				});

			const rotateSubject: SubjectKeys["rotateSubject"] = (subject) =>
				Effect.gen(function* () {
					const row = yield* store.bySubject(subject);

					if (row === undefined) {
						return yield* Effect.fail(
							storageError(
								`Cannot rotate ${subject}: no subject key yet`,
								undefined,
							),
						);
					}

					if (row.destroyedAt !== undefined) {
						return yield* Effect.fail(forgottenOf(row));
					}

					return yield* mint(subject, row.version + 1, row.expiresAt);
				});

			const sweepExpired: SubjectKeys["sweepExpired"] = (now = undefined) =>
				Effect.gen(function* () {
					const at = now ?? DateTime.nowUnsafe();
					const iso = DateTime.formatIso(at);
					const past = yield* store.expired(DateTime.toEpochMillis(at));

					const subjects = [...new Set(past.map((row) => row.subject))];
					let destroyed = 0;

					for (const subject of subjects) {
						// A hold stops a key's expiry: the destroy waits for
						// the release, and the sweep leaves the key alone.
						if (yield* isHeld(subject)) continue;

						const transitioned = yield* store.markDestroyed(subject, iso);

						if (transitioned) {
							yield* dropSubject(subject);
							yield* notifications.notify(subject);

							destroyed += 1;
						}
					}

					return { destroyed };
				});

			const evict: SubjectKeys["evict"] = (subject) =>
				Effect.andThen(dropSubject(subject), notifications.notify(subject));

			const isRestricted: SubjectKeys["isRestricted"] =
				store.isRestricted === undefined
					? undefined
					: (subject) => store.isRestricted!(subject);

			return SubjectKeys.of({
				keyFor,
				open,
				subjectOf,
				destroy,
				evict,
				status,
				rotateSubject,
				sweepExpired,
				...(isRestricted === undefined ? {} : { isRestricted }),
			});
		}),
	);

/**
 * Rewraps every row under a new master key, in batches, touching no event: a
 * rotation that only rewrites the key table. Destroyed rows carry no bytes and
 * are skipped; rows already under `to` are left alone, so a rerun resumes.
 */
export const rewrapSubjectKeys = (options: {
	readonly from: KeyWrap;
	readonly to: KeyWrap;
	readonly batchSize?: number | undefined;
}): Effect.Effect<
	{ readonly rewrapped: number },
	KeyWrapError | DataError,
	SubjectKeyStore
> =>
	Effect.gen(function* () {
		const store = yield* SubjectKeyStore;
		const batchSize = options.batchSize ?? 1000;

		let after: string | undefined;
		let rewrapped = 0;

		for (;;) {
			const batch = yield* store.subjects(after, batchSize);

			if (batch.length === 0) break;

			for (const subject of batch) {
				const rows = yield* store.versions(subject);

				for (const row of rows) {
					if (
						row.wrappedKey === undefined ||
						row.destroyedAt !== undefined ||
						row.wrappedBy === options.to.masterKeyId
					) {
						continue;
					}

					const key = yield* options.from.unwrap(
						row.keyId,
						row.version,
						row.wrappedKey,
					);

					const rewrappedKey = yield* options.to.wrap(
						row.keyId,
						row.version,
						key,
					);

					yield* store.setWrapped(
						row.keyId,
						row.version,
						rewrappedKey,
						options.to.masterKeyId,
					);

					rewrapped += 1;
				}
			}

			after = batch.at(-1);
		}

		return { rewrapped };
	});
