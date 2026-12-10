import { type StorageError, storageError } from "@lemol/framework/core";
import { Clock, DateTime, Effect } from "effect";

/**
 * Per-subject keys held in memory, with fixed bytes: what a spec over a model
 * whose source is `encrypted()` needs, and no store. It has the shape of
 * `privacy`'s `SubjectKeys`, built from `core` and `effect` alone, so a test
 * provides it as that service:
 *
 *   Layer.succeed(SubjectKeys, makeMemorySubjectKeys())
 *
 * Every subject's key is the same 32 bytes, and its id is made from the
 * subject: another instance opens what one sealed, and a run gives the same
 * ciphertext's key every time. It is for tests only — the bytes are known.
 */

/** The subject's key is destroyed, as `SubjectKeys` says it. */
export interface MemorySubjectForgotten {
	readonly _tag: "SubjectForgotten";
	readonly subject: string;
	readonly destroyedAt: string | undefined;
}

export interface MemorySubjectKey {
	readonly keyId: string;
	readonly version: number;
	readonly key: Uint8Array;
}

export type MemorySubjectKeyStatus =
	| {
			readonly state: "active";
			readonly keyId: string;
			readonly version: number;
			readonly expiresAt: number | undefined;
	  }
	| { readonly state: "destroyed"; readonly destroyedAt: string }
	| { readonly state: "unknown"; readonly subject: string };

/** `SubjectKeys`, in memory. */
export interface MemorySubjectKeys {
	readonly keyFor: (
		subject: string,
		options?:
			| { readonly expiresAt?: DateTime.DateTime | undefined }
			| undefined,
	) => Effect.Effect<MemorySubjectKey, MemorySubjectForgotten>;
	readonly open: (
		keyId: string,
		version: number,
	) => Effect.Effect<Uint8Array, MemorySubjectForgotten | StorageError>;
	readonly subjectOf: (
		keyId: string,
		version: number,
	) => Effect.Effect<string | undefined>;
	readonly destroy: (subject: string) => Effect.Effect<void>;
	readonly evict: (subject: string) => Effect.Effect<void>;
	readonly status: (subject: string) => Effect.Effect<MemorySubjectKeyStatus>;
	readonly rotateSubject: (
		subject: string,
	) => Effect.Effect<MemorySubjectKey, MemorySubjectForgotten | StorageError>;
	readonly sweepExpired: (
		now?: DateTime.DateTime | undefined,
	) => Effect.Effect<{ readonly destroyed: number }>;
	readonly isRestricted: (subject: string) => Effect.Effect<boolean>;
}

export interface MemorySubjectKeysOptions {
	/** Every subject's key: 32 bytes. 32 bytes of 1 when left out. */
	readonly key?: Uint8Array | undefined;
	/** Subjects whose processing is restricted. */
	readonly restricted?: ReadonlyArray<string> | undefined;
}

const PREFIX = "mem-";

/**
 * A key id names its subject, each UTF-16 unit in four hex digits: only what
 * a stored value can hold, and every string, lone surrogates and all, comes
 * back the same.
 */
const keyIdOf = (subject: string) => {
	let units = "";

	for (let i = 0; i < subject.length; i++) {
		units += subject.charCodeAt(i).toString(16).padStart(4, "0");
	}

	return `${PREFIX}${units}`;
};

const subjectOfKeyId = (keyId: string): string | undefined => {
	if (!keyId.startsWith(PREFIX)) return undefined;

	const units = keyId.slice(PREFIX.length);

	if (!/^(?:[0-9a-f]{4})*$/.test(units)) return undefined;

	let subject = "";

	for (let i = 0; i < units.length; i += 4) {
		subject += String.fromCharCode(Number.parseInt(units.slice(i, i + 4), 16));
	}

	return subject;
};

interface Held {
	version: number;
	expiresAt: number | undefined;
}

/**
 * `SubjectKeys` in memory, for tests. What it does as the stored service
 * does: a destroyed or expired subject fails with `SubjectForgotten`, an
 * expired key is destroyed on use or by `sweepExpired` — a key minted
 * already past its end is handed back, and the next use destroys it — and a
 * key id it never gave, or a version past the last it gave (before a
 * destroy too), fails as unknown, with a `StorageError`. What it
 * does not: it holds no rows, so another instance, which has not seen the
 * subject, opens any version of its key id with the same bytes — which is
 * how one instance opens what another sealed.
 */
export const makeMemorySubjectKeys = (
	options: MemorySubjectKeysOptions = {},
): MemorySubjectKeys => {
	const given = options.key ?? new Uint8Array(32).fill(1);

	if (given.length !== 32) {
		throw new Error(
			`makeMemorySubjectKeys: a key is 32 bytes, not ${given.length}`,
		);
	}

	// A copy: what the caller does to theirs, or to a key handed back, never
	// changes the bytes.
	const bytes = new Uint8Array(given);
	const held = new Map<string, Held>();
	/** When each destroyed subject was, and the last version it had. */
	const destroyed = new Map<string, { at: string; version: number }>();
	const restricted = new Set(options.restricted ?? []);

	const forgotten = (subject: string): MemorySubjectForgotten => ({
		_tag: "SubjectForgotten",
		subject,
		destroyedAt: destroyed.get(subject)?.at,
	});

	const unknown = (keyId: string, version: number) =>
		storageError(`No subject key ${keyId} v${version}`, undefined);

	const keyOf = (subject: string, version: number): MemorySubjectKey => ({
		keyId: keyIdOf(subject),
		version,
		key: new Uint8Array(bytes),
	});

	const destroyAt = (subject: string, millis: number) => {
		if (!destroyed.has(subject)) {
			destroyed.set(subject, {
				at: new Date(millis).toISOString(),
				// A subject destroyed before its first key had version 1 all
				// the same: the stored service writes that row to destroy it.
				version: held.get(subject)?.version ?? 1,
			});
		}

		held.delete(subject);
	};

	/** Destroys the subject's key if it is past its end; whether it was. */
	const expire = (subject: string, now: number): boolean => {
		const expiresAt = held.get(subject)?.expiresAt;

		if (expiresAt === undefined || expiresAt > now) return false;

		destroyAt(subject, now);

		return true;
	};

	/** The subject a key id and version name, if this instance could give them. */
	const named = (keyId: string, version: number): string | undefined => {
		const subject = subjectOfKeyId(keyId);

		if (subject === undefined || !Number.isInteger(version) || version < 1) {
			return undefined;
		}

		const current =
			held.get(subject)?.version ?? destroyed.get(subject)?.version;

		return current !== undefined && version > current ? undefined : subject;
	};

	const keyFor: MemorySubjectKeys["keyFor"] = (subject, keyOptions) =>
		Effect.flatMap(Clock.currentTimeMillis, (now) => {
			if (destroyed.has(subject) || expire(subject, now)) {
				return Effect.fail(forgotten(subject));
			}

			const current = held.get(subject);

			if (current !== undefined) {
				return Effect.succeed(keyOf(subject, current.version));
			}

			const expiresAt =
				keyOptions?.expiresAt === undefined
					? undefined
					: DateTime.toEpochMillis(keyOptions.expiresAt);

			// Minted even past its end, as the stored service mints it: the end
			// is read on the next use.
			held.set(subject, { version: 1, expiresAt });

			return Effect.succeed(keyOf(subject, 1));
		});

	const open: MemorySubjectKeys["open"] = (keyId, version) =>
		Effect.flatMap(
			Clock.currentTimeMillis,
			(now): ReturnType<MemorySubjectKeys["open"]> => {
				const subject = named(keyId, version);

				if (subject === undefined) return Effect.fail(unknown(keyId, version));

				if (destroyed.has(subject)) return Effect.fail(forgotten(subject));

				if (expire(subject, now)) return Effect.fail(forgotten(subject));

				return Effect.succeed(new Uint8Array(bytes));
			},
		);

	return {
		keyFor,
		open,
		subjectOf: (keyId, version) =>
			Effect.sync(() => {
				const subject = named(keyId, version);

				return subject === undefined || destroyed.has(subject)
					? undefined
					: subject;
			}),
		destroy: (subject) =>
			Effect.flatMap(Clock.currentTimeMillis, (now) =>
				Effect.sync(() => destroyAt(subject, now)),
			),
		evict: () => Effect.void,
		status: (subject) =>
			Effect.sync((): MemorySubjectKeyStatus => {
				const at = destroyed.get(subject);

				if (at !== undefined) {
					return { state: "destroyed", destroyedAt: at.at };
				}

				const current = held.get(subject);

				return current === undefined
					? { state: "unknown", subject }
					: {
							state: "active",
							keyId: keyIdOf(subject),
							version: current.version,
							expiresAt: current.expiresAt,
						};
			}),
		rotateSubject: (subject) =>
			Effect.flatMap(
				Clock.currentTimeMillis,
				(now): ReturnType<MemorySubjectKeys["rotateSubject"]> => {
					if (destroyed.has(subject) || expire(subject, now)) {
						return Effect.fail(forgotten(subject));
					}

					const current = held.get(subject);

					if (current === undefined) {
						return Effect.fail(
							storageError(
								`Cannot rotate ${subject}: no subject key yet`,
								undefined,
							),
						);
					}

					current.version += 1;

					return Effect.succeed(keyOf(subject, current.version));
				},
			),
		sweepExpired: (at) =>
			Effect.flatMap(Clock.currentTimeMillis, (now) =>
				Effect.sync(() => {
					const until = at === undefined ? now : DateTime.toEpochMillis(at);
					let count = 0;

					for (const subject of held.keys()) {
						if (expire(subject, until)) count++;
					}

					return { destroyed: count };
				}),
			),
		isRestricted: (subject) => Effect.sync(() => restricted.has(subject)),
	};
};
