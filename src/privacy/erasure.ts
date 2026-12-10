import {
	type DataError,
	type EventSource,
	type SubjectForgottenEvent,
	storageError,
} from "@lemol/framework/core";
import { Duration, Effect } from "effect";
import { protectedValuePrefix } from "./protected-value";

/**
 * Forgetting a subject everywhere the framework stores or feeds: the key,
 * the snapshots, the read models, the consumers and a ledger of requests.
 * Each store implements `Erasure` over its own tables.
 *
 * @module privacy/erasure
 */

/** Why a subject is forgotten and who asked: both go into the marker. */
export interface ForgetOptions {
	/** Names the request, never the person: it is stored for good. */
	readonly reason: string;
	readonly actor: string;
}

/** What one `forget` did. */
export interface Forgotten {
	readonly subject: string;
	/** When the request was met, as ISO: the first `forget`'s, on a rerun. */
	readonly forgottenAt: string;
	/** Whether this call appended the marker; false when it was already there. */
	readonly appended: boolean;
	/** The snapshot rows this call deleted. */
	readonly snapshotsDeleted: number;
}

export type ErasureStatus = "open" | "met" | "all";

/**
 * One entry of the ledger: a subject's id and dates, nothing else. `age` is
 * how long it waited — until now while open, until it was met once met —
 * so a deadline of a month can be watched.
 */
export interface ErasureRequest {
	readonly subject: string;
	readonly requestedAt: string;
	readonly forgottenAt: string | undefined;
	readonly age: Duration.Duration;
}

/** What the framework's own tables still hold of a forgotten subject. */
export type ErasureRemainder =
	| {
			readonly kind: "event";
			readonly eventId: string;
			readonly aggregate: readonly [string, string];
	  }
	| {
			readonly kind: "snapshot";
			readonly table: string;
			readonly aggregate: readonly [string, string];
	  };

/**
 * The evidence that an erasure was done: what remains, by the subject index,
 * and the ledger's entry. An empty `remaining` is the answer wanted.
 */
export interface ErasureVerification {
	readonly subject: string;
	readonly remaining: ReadonlyArray<ErasureRemainder>;
	readonly request: ErasureRequest | undefined;
}

/**
 * Forgetting, on one store. `R` is what the inline projections' `forget`
 * hooks need: they run in the forgetting transaction.
 */
export interface Erasure<R = never> {
	/**
	 * In one transaction: takes the subject's key row, appends the
	 * `SubjectForgotten` marker to the subject's `$subject` stream, destroys
	 * the subject's keys, deletes the snapshot of every aggregate the subject
	 * index names, runs the inline projections' `forget`, and closes the
	 * ledger's entry. Run again, it appends nothing and changes nothing; a
	 * subject never seen is recorded all the same, and fenced.
	 */
	readonly forget: (
		subject: string,
		options: ForgetOptions,
	) => Effect.Effect<Forgotten, DataError, R>;
	/** Records when the request came in; a second request keeps the first date. */
	readonly requestErasure: (
		subject: string,
		options?: { readonly receivedAt?: Date | undefined } | undefined,
	) => Effect.Effect<ErasureRequest, DataError>;
	/** The ledger, oldest request first. */
	readonly erasureRequests: (options?: {
		readonly status?: ErasureStatus | undefined;
	}) => Effect.Effect<ReadonlyArray<ErasureRequest>, DataError>;
	/** What of the subject the framework's own tables still hold. */
	readonly verifyForgotten: (
		subject: string,
	) => Effect.Effect<ErasureVerification, DataError>;
	/**
	 * Forgets each subject again, after a restore from a backup older than
	 * their `forget`: the entries are what `onForgotten` kept where the
	 * restore did not reach. Answers how many were appended anew.
	 */
	readonly reapplyErasures: (
		entries: Iterable<{ readonly subject: string }>,
		options?: ForgetOptions | undefined,
	) => Effect.Effect<number, DataError, R>;
}

/** What every store's erasure is made with. */
export interface ErasureOptions<P> {
	/** Every source that writes to the log: which of them are protected. */
	readonly sources: ReadonlyArray<EventSource<any, any>>;
	/**
	 * The projections a bus runs inline: they reach the marker in the
	 * forgetting transaction. The bus never sees the marker, so the
	 * erasure applies it to them itself.
	 */
	readonly projections?: ReadonlyArray<P> | undefined;
	/** The ledger table; `erasure_requests` by default. */
	readonly ledgerTable?: string | undefined;
	/**
	 * Told once `forget` returns, with the ledger's entry: keep it where a
	 * restore of the database does not reach, to `reapplyErasures` after one.
	 */
	readonly onForgotten?:
		| ((request: ErasureRequest) => Effect.Effect<void>)
		| undefined;
}

export const DEFAULT_LEDGER_TABLE = "erasure_requests";

export const reapplyReason: ForgetOptions = {
	reason: "reapplied after a restore",
	actor: "system",
};

/** The marker as it is appended. */
export const forgottenMarker = (
	subject: string,
	options: ForgetOptions,
): SubjectForgottenEvent => ({
	_tag: "SubjectForgotten",
	subject,
	reason: options.reason,
	actor: options.actor,
});

/** The ledger's row as an entry, its age measured against `now`. */
export const erasureRequestOf = (
	row: {
		readonly subject: string;
		readonly requestedAt: Date;
		readonly forgottenAt: Date | undefined;
	},
	now: number,
): ErasureRequest => ({
	subject: row.subject,
	requestedAt: row.requestedAt.toISOString(),
	forgottenAt: row.forgottenAt?.toISOString(),
	age: Duration.millis(
		Math.max(
			0,
			(row.forgottenAt?.getTime() ?? now) - row.requestedAt.getTime(),
		),
	),
});

/** Which aggregate types are written through a protection. */
export const protectedTypes = (
	sources: ReadonlyArray<EventSource<any, any>>,
): ReadonlySet<string> =>
	new Set(
		sources
			.filter((source) => source.protect !== undefined)
			.map((source) => source.aggregateType),
	);

/**
 * Whether a stored snapshot still holds a value sealed under one of the
 * subject's keys: ciphertext that outlives its cipher. One written after
 * the `forget` holds the erased values in the clear, and none of these.
 */
export const holdsSealedValue = (
	payload: string,
	keyIds: ReadonlyArray<string>,
): boolean =>
	keyIds.some((keyId) => payload.includes(`${protectedValuePrefix}${keyId}.`));

/**
 * What remains of the subject in its indexed events: an event of an
 * unprotected source reads in the clear whatever the key, and one of a
 * protected source reads while the subject's key lives.
 */
export const remainingEvents = (
	rows: ReadonlyArray<{
		readonly eventId: string;
		readonly aggregateType: string;
		readonly aggregateId: string;
	}>,
	protectedAggregates: ReadonlySet<string>,
	keyDestroyed: boolean,
): ReadonlyArray<ErasureRemainder> =>
	rows
		.filter(
			(row) => !keyDestroyed || !protectedAggregates.has(row.aggregateType),
		)
		.map((row) => ({
			kind: "event",
			eventId: row.eventId,
			aggregate: [row.aggregateType, row.aggregateId] as const,
		}));

/**
 * What remains of the subject in snapshots: one of an unprotected source is
 * in the clear, one of a protected source remains while it holds a value
 * sealed under the subject's keys.
 */
export const remainingSnapshots = (
	rows: ReadonlyArray<{
		readonly table: string;
		readonly aggregateType: string;
		readonly aggregateId: string;
		readonly payload: string;
	}>,
	protectedAggregates: ReadonlySet<string>,
	keyIds: ReadonlyArray<string>,
): ReadonlyArray<ErasureRemainder> =>
	rows
		.filter(
			(row) =>
				!protectedAggregates.has(row.aggregateType) ||
				holdsSealedValue(row.payload, keyIds),
		)
		.map((row) => ({
			kind: "snapshot",
			table: row.table,
			aggregate: [row.aggregateType, row.aggregateId] as const,
		}));

const dataErrorTags: ReadonlySet<unknown> = new Set([
	"ConcurrencyConflict",
	"SerializationError",
	"StorageError",
	"ConstraintViolation",
	"StreamDeleted",
	"LifecycleMigrationRequired",
	"SubjectForgotten",
]);

/**
 * An inline projection's `forget` that fails takes the whole `forget` back;
 * what it failed with is told as a `DataError`, the one error `forget` has.
 */
export const inlineForgetFailed =
	(projection: string, subject: string) =>
	<A, R>(
		effect: Effect.Effect<A, unknown, R>,
	): Effect.Effect<A, DataError, R> =>
		Effect.mapError(effect, (error) =>
			typeof error === "object" &&
			error !== null &&
			dataErrorTags.has((error as { readonly _tag?: unknown })._tag)
				? (error as DataError)
				: storageError(
						`Projection ${projection} failed to forget ${subject}`,
						error,
					),
		);
