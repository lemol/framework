import { type DateTime, Effect } from "effect";

/**
 * Per-subject keys held in memory, with fixed bytes: what a spec over a model
 * whose source is `encrypted()` needs, and no store. It has the shape of
 * `privacy`'s `SubjectKeys`, built from nothing but `effect`, so a test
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
	) => Effect.Effect<Uint8Array, MemorySubjectForgotten>;
	readonly subjectOf: (
		keyId: string,
		version: number,
	) => Effect.Effect<string | undefined>;
	readonly destroy: (subject: string) => Effect.Effect<void>;
	readonly evict: (subject: string) => Effect.Effect<void>;
	readonly status: (subject: string) => Effect.Effect<MemorySubjectKeyStatus>;
	readonly rotateSubject: (
		subject: string,
	) => Effect.Effect<MemorySubjectKey, MemorySubjectForgotten>;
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

const hex = (text: string) =>
	Array.from(new TextEncoder().encode(text), (byte) =>
		byte.toString(16).padStart(2, "0"),
	).join("");

const unhex = (text: string): string | undefined => {
	if (!/^(?:[0-9a-f]{2})*$/.test(text)) return undefined;

	const bytes = new Uint8Array(text.length / 2);

	for (let i = 0; i < bytes.length; i++) {
		bytes[i] = Number.parseInt(text.slice(i * 2, i * 2 + 2), 16);
	}

	return new TextDecoder().decode(bytes);
};

/** A key id names its subject, in hex: only what a stored value can hold. */
const keyIdOf = (subject: string) => `${PREFIX}${hex(subject)}`;

const subjectOfKeyId = (keyId: string): string | undefined =>
	keyId.startsWith(PREFIX) ? unhex(keyId.slice(PREFIX.length)) : undefined;

export const makeMemorySubjectKeys = (
	options: MemorySubjectKeysOptions = {},
): MemorySubjectKeys => {
	const bytes = options.key ?? new Uint8Array(32).fill(1);

	if (bytes.length !== 32) {
		throw new Error(
			`makeMemorySubjectKeys: a key is 32 bytes, not ${bytes.length}`,
		);
	}

	const versions = new Map<string, number>();
	const destroyed = new Map<string, string>();
	const restricted = new Set(options.restricted ?? []);

	const forgotten = (subject: string): MemorySubjectForgotten => ({
		_tag: "SubjectForgotten",
		subject,
		destroyedAt: destroyed.get(subject),
	});

	const keyOf = (subject: string, version: number): MemorySubjectKey => ({
		keyId: keyIdOf(subject),
		version,
		key: bytes,
	});

	const keyFor: MemorySubjectKeys["keyFor"] = (subject) =>
		Effect.suspend(() => {
			if (destroyed.has(subject)) return Effect.fail(forgotten(subject));

			const version = versions.get(subject) ?? 1;

			versions.set(subject, version);

			return Effect.succeed(keyOf(subject, version));
		});

	const open: MemorySubjectKeys["open"] = (keyId) =>
		Effect.suspend(() => {
			const subject = subjectOfKeyId(keyId);

			if (subject !== undefined && destroyed.has(subject)) {
				return Effect.fail(forgotten(subject));
			}

			return Effect.succeed(bytes);
		});

	return {
		keyFor,
		open,
		subjectOf: (keyId) => Effect.sync(() => subjectOfKeyId(keyId)),
		destroy: (subject) =>
			Effect.sync(() => {
				if (!destroyed.has(subject)) {
					destroyed.set(subject, new Date().toISOString());
				}

				versions.delete(subject);
			}),
		evict: () => Effect.void,
		status: (subject) =>
			Effect.sync((): MemorySubjectKeyStatus => {
				const at = destroyed.get(subject);

				if (at !== undefined) return { state: "destroyed", destroyedAt: at };

				const version = versions.get(subject);

				return version === undefined
					? { state: "unknown", subject }
					: {
							state: "active",
							keyId: keyIdOf(subject),
							version,
							expiresAt: undefined,
						};
			}),
		rotateSubject: (subject) =>
			Effect.suspend(() => {
				if (destroyed.has(subject)) return Effect.fail(forgotten(subject));

				const version = (versions.get(subject) ?? 0) + 1;

				versions.set(subject, version);

				return Effect.succeed(keyOf(subject, version));
			}),
		sweepExpired: () => Effect.succeed({ destroyed: 0 }),
		isRestricted: (subject) => Effect.sync(() => restricted.has(subject)),
	};
};
