import { Effect, type Schema } from "effect";
import type {
	BatchPayloadTransform,
	PayloadTransform,
	SyncPayloadTransform,
} from "./payload";
import type { PersonalSubject } from "./personal";
import type { UpcasterRegistry } from "./types";

/**
 * What a protection is built over: a source's declarations. The events'
 * codec and the subject the source states once, and the snapshot codec when
 * the repository keeps snapshots.
 */
export interface ProtectionTarget {
	readonly aggregateType: string;
	readonly events: Schema.Top;
	readonly subject?: PersonalSubject | undefined;
	readonly snapshots?: Schema.Top | undefined;
	/**
	 * The version `events` is at, and the upcasters that bring an older
	 * payload to it: what a projection gives, so a protection that reads
	 * before the upcasters can find where a declared field was when an
	 * event was written. A store gives neither.
	 */
	readonly schemaVersion?: number | undefined;
	readonly upcasters?: UpcasterRegistry | undefined;
}

/** A protection bound to one source: its declarations walked once. */
export interface BoundProtection<R = never> {
	/**
	 * The transform, made with the services it needs. A store or a projection
	 * runs it where it needs the transform, so what it requires is theirs to
	 * provide: a missing key service is a type error, not ciphertext handed to
	 * `evolve`.
	 */
	readonly transform: Effect.Effect<PayloadTransform, never, R>;
	readonly projectionTransform?:
		| Effect.Effect<PayloadTransform, never, R>
		| undefined;
}

/**
 * How a source's declared fields are protected at rest, as a repository's
 * `protect` takes it: `encrypted()` in `privacy`. Opt-in, per source: a
 * source without it stores what it stores, declared fields included.
 *
 * `bind` walks the declarations and refuses what it cannot stand behind, as
 * `personalFields` does, when the repository or the projection is made.
 */
export interface Protection<R = never> {
	readonly _tag: "Protection";
	/**
	 * The name a policy requires this protection by: `encrypted()` is
	 * `encrypted`, `keptApart()` is `kept-apart`, and one of the
	 * application's own is named where it is made. `none`, `either` and
	 * `unnamed` are a policy's own words and cannot be a name.
	 */
	readonly name?: string | undefined;
	readonly bind: (target: ProtectionTarget) => BoundProtection<R>;
}

/** A protection that can also prepare statements for an atomic batch. */
export interface BatchProtection<R = never, B = never> extends Protection<R> {
	readonly bind: (target: ProtectionTarget) => BoundProtection<R> & {
		readonly batchTransform: Effect.Effect<BatchPayloadTransform, never, B>;
	};
}

/** A protection that can also run inside a synchronous transaction. */
export interface SyncProtection<R = never, S = never> extends Protection<R> {
	readonly bind: (target: ProtectionTarget) => BoundProtection<R> & {
		readonly syncTransform: Effect.Effect<SyncPayloadTransform, never, S>;
	};
}

/** A protection with both the synchronous and the batch faces. */
export interface SyncBatchProtection<
	R = never,
	S = never,
	B = never,
> extends Protection<R> {
	readonly bind: (target: ProtectionTarget) => BoundProtection<R> & {
		readonly syncTransform: Effect.Effect<SyncPayloadTransform, never, S>;
		readonly batchTransform: Effect.Effect<BatchPayloadTransform, never, B>;
	};
}

/**
 * What a source's protection requires, read off its type, including an
 * annotated source whose protection only may be there: an unknown
 * requirement refuses to run until the caller states what it provides.
 */
export type ProtectionServices<S> = "protect" extends keyof S
	? S extends { readonly protect?: infer P }
		? Exclude<P, undefined> extends Protection<infer R>
			? R
			: Exclude<P, undefined> extends never
				? never
				: unknown
		: never
	: never;

/**
 * What a source's synchronous protection requires: the synchronous face
 * (`S`), for a projection or a repository that reads it inside a
 * synchronous transaction and cannot wait for the effectful one. Sources
 * without a synchronous protection need nothing extra; a source whose
 * protection only may be there refuses to run until the caller states
 * what it provides.
 */
export type SyncProtectionServices<S> = "protect" extends keyof S
	? S extends { readonly protect?: infer P }
		? Exclude<P, undefined> extends SyncProtection<any, infer SyncServices>
			? SyncServices
			: Exclude<P, undefined> extends never
				? never
				: unknown
		: never
	: never;

/**
 * Refuses a config that states both a protection and a hand-written
 * transform: one payload goes through one of them.
 */
export const refuseProtectWithPayload = (config: {
	readonly aggregateType: string;
	readonly payload?: unknown;
	readonly protect?: unknown;
}): void => {
	if (config.protect !== undefined && config.payload !== undefined) {
		throw new Error(
			`${config.aggregateType} states both protect and payload: a payload goes through one of them`,
		);
	}
};

const unprotectedMark: unique symbol = Symbol.for(
	"@lemol/framework/core/unprotected",
);

/**
 * A place's own word that its declared fields are stored as they are: no
 * protection. With no preset in force it changes nothing, as no `protect`
 * would; under `layerPrivacy` it stops the preset's protection from being
 * applied, and the check at start refuses it wherever the preset asks for
 * protection, naming the source, the path and the clause.
 */
export const unprotected = (): SyncBatchProtection<never, never, never> =>
	({
		_tag: "Protection",
		[unprotectedMark]: true,
		bind: () => ({
			transform: Effect.succeed({
				encode: (payload: Schema.Json) => Effect.succeed(payload),
				decode: (payload: Schema.Json) => Effect.succeed(payload),
			}),
			syncTransform: Effect.succeed({
				encode: (payload: Schema.Json) => payload,
				decode: (payload: Schema.Json) => payload,
			}),
			batchTransform: Effect.succeed({
				encode: (payload: Schema.Json) => Effect.succeed({ payload }),
				decode: (payload: Schema.Json) => Effect.succeed(payload),
			}),
		}),
	}) as SyncBatchProtection<never, never, never>;

/** Whether a `protect` is `unprotected()`. */
export const isUnprotected = (protect: unknown): boolean =>
	typeof protect === "object" &&
	protect !== null &&
	(protect as Record<symbol, unknown>)[unprotectedMark] === true;
