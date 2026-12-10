import {
	type CategoryRetentionRules,
	type CorrectionTarget,
	type DataError,
	type EventSource,
	type EventSubject,
	type Hold,
	type HoldOptions,
	type HoldReleased,
	type HoldTarget,
	type PersonalSubject,
	type SubjectCorrectedEvent,
	type SubjectForgottenEvent,
	type SubjectRestrictedEvent,
	type SubjectRestrictionLiftedEvent,
	type SubjectStatus,
	aggregateSubject,
	declaredPersonalFields,
	isAggregateSubject,
	storageError,
	subjectsOfEvent,
	upcast,
	valuesAtSubjectPath,
} from "@lemol/framework/core";
import { Duration, Effect, Predicate, Result, Schema } from "effect";
import { parseProtectedValue, protectedValuePrefix } from "./protected-value";
import type { RetentionSweeper } from "./retention";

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

/** Why a subject's processing is restricted or lifted, and who asked. */
export interface RestrictionOptions {
	/** Names the request, never the person: it is stored for good. */
	readonly reason: string;
	readonly actor: string;
}

/** What one `restrict` did. */
export interface Restricted {
	readonly subject: string;
	/** When the restriction took effect, as ISO: the first `restrict`'s, on a rerun. */
	readonly restrictedAt: string;
	/** Whether this call appended the marker; false when already restricted. */
	readonly appended: boolean;
}

/** What one `liftRestriction` did. */
export interface RestrictionLifted {
	readonly subject: string;
	/** When the restriction was lifted, as ISO. */
	readonly liftedAt: string;
	/** Whether this call appended the marker; false when not restricted. */
	readonly appended: boolean;
}

/** What one `forget` did when it erased. */
export interface Forgotten {
	readonly status: "forgotten";
	readonly subject: string;
	/** When the request was met, as ISO: the first `forget`'s, on a rerun. */
	readonly forgottenAt: string;
	/** Whether this call appended the marker; false when it was already there. */
	readonly appended: boolean;
	/** The snapshot rows this call deleted. */
	readonly snapshotsDeleted: number;
	/**
	 * The subject's personal tags this call deleted from the tags table (see
	 * `personalTag`): the events stay, no longer found by them.
	 */
	readonly tagsDeleted: number;
}

/**
 * What one `forget` did inside a rule's `keepAtLeast`: it erased nothing,
 * restricted the subject, and recorded the request as deferred until the
 * minimum ends, when the sweeper completes it. The counts say what it did
 * not do, so code that reads a `Forgotten` reads this the same way.
 */
export interface ForgetDeferred {
	readonly status: "deferred";
	readonly subject: string;
	/** When the minimum ends and the sweeper erases, as ISO. */
	readonly until: string;
	/** The subject is restricted while the request waits. */
	readonly restricted: true;
	/** When the request came in, as ISO: the first request's, on a rerun. */
	readonly requestedAt: string;
	readonly forgottenAt: undefined;
	readonly appended: false;
	readonly snapshotsDeleted: 0;
	readonly tagsDeleted: 0;
}

/** What one `forget` answers: erased now, or deferred by a duty to keep. */
export type ForgetOutcome = Forgotten | ForgetDeferred;

/** Correcting every kept-apart field of a subject in one category. */
export interface CorrectByCategory {
	readonly category: string;
	readonly value: Schema.Json;
	readonly reason?: string | undefined;
	readonly actor?: string | undefined;
}

/** Correcting one kept-apart field of a subject in one event, by declared path. */
export interface CorrectByEventPath {
	readonly eventId: string;
	readonly path: string;
	readonly value: Schema.Json;
	readonly reason?: string | undefined;
	readonly actor?: string | undefined;
}

/** What to correct for a kept-apart subject, and optionally why and by whom. */
export type CorrectOptions = CorrectByCategory | CorrectByEventPath;

/** What one `correct` did. */
export interface Corrected {
	readonly subject: string;
	/** What was addressed: a category, or one event and path. */
	readonly target: CorrectionTarget;
	/** When the correction was recorded, as ISO. */
	readonly correctedAt: string;
	/** How many kept-value fields were updated. */
	readonly fieldsUpdated: number;
	/** How many rows of the values table were updated. */
	readonly rowsUpdated: number;
	/** The snapshot rows this call deleted. */
	readonly snapshotsDeleted: number;
}

/**
 * Which entries of the ledger to list: `open` ones wait on nobody but the
 * controller, `deferred` ones on a duty to keep, `held` ones on a hold,
 * `done` (or `met`, its older name) ones are erased.
 */
export type ErasureStatus =
	| "open"
	| "deferred"
	| "held"
	| "done"
	| "met"
	| "all";

/** Where one request stands. */
export type ErasureRequestStatus = "open" | "deferred" | "held" | "done";

/**
 * One entry of the ledger: a subject's id and dates, nothing else. `age` is
 * how long it waited — until now while open, deferred or held, until it was
 * met once met — so a deadline of a month can be watched.
 */
export interface ErasureRequest {
	readonly subject: string;
	readonly status: ErasureRequestStatus;
	readonly requestedAt: string;
	/**
	 * When a duty to keep ends and the sweeper erases, as ISO: set once a
	 * `forget` was deferred, and kept once it is done.
	 */
	readonly deferredUntil: string | undefined;
	readonly forgottenAt: string | undefined;
	/**
	 * Why the subject is held, as the hold names it: present only while a
	 * hold stands over the subject, and gone on release.
	 */
	readonly heldReason?: string | undefined;
	readonly age: Duration.Duration;
}

/**
 * Why something is reported: a value of the subject in the clear, one sealed
 * under a key still alive, ciphertext left in a snapshot `forget` deleted, or
 * a snapshot that cannot be read for want of its codec.
 */
export type RemainderReason =
	| "readable"
	| "key-alive"
	| "sealed"
	| "unverifiable";

/** What the framework's own tables still hold of a forgotten subject. */
export type ErasureRemainder =
	| {
			readonly kind: "event";
			readonly eventId: string;
			readonly aggregate: readonly [string, string];
			readonly reason: RemainderReason;
	  }
	| {
			readonly kind: "snapshot";
			readonly table: string;
			readonly aggregate: readonly [string, string];
			readonly reason: RemainderReason;
	  }
	| {
			/**
			 * A queued command or outbox message of the subject not yet
			 * delivered: waiting, failed, or scheduled for later.
			 */
			readonly kind: "message";
			readonly queue: string;
			readonly id: string;
			readonly state: "pending" | "failed" | "scheduled";
			readonly reason: RemainderReason;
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
export interface Erasure<R = never> extends RetentionSweeper<R> {
	/**
	 * In one transaction: takes the subject's key row, appends the
	 * `SubjectForgotten` marker to the subject's `$subject` stream, destroys
	 * the subject's keys, deletes the snapshot of every aggregate the subject
	 * index names, runs the inline projections' `forget`, and closes the
	 * ledger's entry. Run again, it appends nothing and changes nothing; a
	 * subject never seen is recorded all the same, and fenced.
	 *
	 * Inside a retention rule's `keepAtLeast` for any of the subject's data,
	 * it erases nothing and does not fail: it restricts the subject, records
	 * the request as deferred until the latest such minimum ends, and
	 * answers `{ status: "deferred", until, restricted: true }`. The sweeper
	 * completes it on that date.
	 */
	readonly forget: (
		subject: string,
		options: ForgetOptions,
	) => Effect.Effect<ForgetOutcome, DataError, R>;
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
	 * restore did not reach. The ledger takes back each entry's own dates —
	 * the earlier of the two where the restored ledger holds one — so the
	 * evidence says when the request came in and was first met, not when it
	 * was replayed. Answers how many were appended anew.
	 */
	readonly reapplyErasures: (
		entries: Iterable<ErasureLedgerEntry>,
		options?: ForgetOptions | undefined,
	) => Effect.Effect<number, DataError, R>;
	/**
	 * Restricts processing of `subject` (GDPR Art. 18): keeps the data, appends
	 * `SubjectRestricted` to the subject's `$subject` stream, runs inline
	 * projections, and refuses dispatches that would append events holding the
	 * subject's declared data unless the command is marked allowed. Run again,
	 * it appends nothing; on a forgotten subject it fails with `SubjectForgotten`.
	 */
	readonly restrict: (
		subject: string,
		options: RestrictionOptions,
	) => Effect.Effect<Restricted, DataError, R>;
	/**
	 * Lifts a processing restriction on `subject`: removes the restriction,
	 * appends `SubjectRestrictionLifted` to the subject's `$subject` stream,
	 * runs inline projections, and restores dispatch. Run on an active subject,
	 * it appends nothing; on a forgotten subject it fails with `SubjectForgotten`.
	 */
	readonly liftRestriction: (
		subject: string,
		options: RestrictionOptions,
	) => Effect.Effect<RestrictionLifted, DataError, R>;
	/** Answers `"active"`, `"restricted"` or `"forgotten"` for `subject`. */
	readonly subjectStatus: (
		subject: string,
	) => Effect.Effect<SubjectStatus, DataError>;
	/**
	 * Holds the target's data where it is (GDPR Art. 17(3)(e)): appends a
	 * `SubjectHoldPlaced` marker to the framework's stream, and from then
	 * on `forget`, the sweeper, `tombstone`, `redact` and a key's expiry
	 * leave it alone and fail with `OnHold`. Run again, it appends nothing
	 * and reports the standing hold; on a forgotten subject it fails with
	 * `SubjectForgotten`.
	 */
	readonly placeHold: (
		target: HoldTarget,
		options: HoldOptions,
	) => Effect.Effect<Hold, DataError, R>;
	/**
	 * Lifts a hold: removes it and appends `SubjectHoldReleased` to the
	 * framework's stream. Whatever was deferred runs on the next `forget`
	 * or sweep. Run where no hold stands, it appends nothing.
	 */
	readonly releaseHold: (
		target: HoldTarget,
		options: HoldOptions,
	) => Effect.Effect<HoldReleased, DataError, R>;
}

/**
 * An entry as `onForgotten` was told it, to be given back to
 * `reapplyErasures`. Without its dates the replay's own are taken.
 */
export interface ErasureLedgerEntry {
	readonly subject: string;
	readonly requestedAt?: string | undefined;
	readonly forgottenAt?: string | undefined;
}

/**
 * A source as the erasure reads it: a repository's config will do. Its
 * snapshot codec, when it has snapshots, is what lets `verifyForgotten` tell
 * a snapshot that holds the erased values from one that holds the subject's.
 */
export interface ErasureSource extends EventSource<any, any> {
	readonly snapshots?: { readonly codec: Schema.Top } | undefined;
}

/** What every store's erasure is made with. */
export interface ErasureOptions<P> {
	/**
	 * Every source that writes to the log. One with declared fields must be
	 * protected, or the erasure is refused where it is made.
	 */
	readonly sources: ReadonlyArray<ErasureSource>;
	/**
	 * The projections a bus runs inline: they reach the marker in the
	 * forgetting transaction. The bus never sees the marker, so the
	 * erasure applies it to them itself.
	 */
	readonly projections?: ReadonlyArray<P> | undefined;
	/** The ledger table; `erasure_requests` by default. */
	readonly ledgerTable?: string | undefined;
	/** Category-level retention rules applied across `sources`. */
	readonly retention?: CategoryRetentionRules | undefined;
	/**
	 * Told once the forgetting transaction has committed — never from inside
	 * another, which `forget` refuses — with the ledger's entry: keep it where
	 * a restore of the database does not reach, to `reapplyErasures` after
	 * one. It is told on every `forget`, a rerun's included, and the entry is
	 * the same each time, since the ledger keeps its first dates: write it
	 * keyed by subject, so a second telling changes nothing. A process that
	 * stops between the commit and the telling misses one; the ledger's met
	 * entries (`erasureRequests({ status: "met" })`) are what to reconcile
	 * the copy against.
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

/** The `SubjectRestricted` marker as it is appended. */
export const restrictedMarker = (
	subject: string,
	options: RestrictionOptions,
): SubjectRestrictedEvent => ({
	_tag: "SubjectRestricted",
	subject,
	reason: options.reason,
	actor: options.actor,
});

/** The `SubjectRestrictionLifted` marker as it is appended. */
export const restrictionLiftedMarker = (
	subject: string,
	options: RestrictionOptions,
): SubjectRestrictionLiftedEvent => ({
	_tag: "SubjectRestrictionLifted",
	subject,
	reason: options.reason,
	actor: options.actor,
});

/** The stream a hold marker goes to: the subject, or the aggregate's id. */
export const holdStreamOf = (target: HoldTarget): string =>
	"subject" in target ? target.subject : target.aggregate[1];

/**
 * The `SubjectHoldPlaced` marker as it is appended. The annotation is left
 * off so the inferred union carries no `undefined`: it assigns to both
 * `SubjectHoldPlacedEvent` and `Schema.Json`.
 */
export const holdPlacedMarker = (target: HoldTarget, options: HoldOptions) =>
	"subject" in target
		? {
				_tag: "SubjectHoldPlaced",
				subject: target.subject,
				reason: options.reason,
				actor: options.actor,
			}
		: {
				_tag: "SubjectHoldPlaced",
				subject: target.aggregate[1],
				aggregateType: target.aggregate[0],
				aggregateId: target.aggregate[1],
				reason: options.reason,
				actor: options.actor,
			};

/**
 * The `SubjectHoldReleased` marker as it is appended, with the same
 * inference as `holdPlacedMarker`.
 */
export const holdReleasedMarker = (target: HoldTarget, options: HoldOptions) =>
	"subject" in target
		? {
				_tag: "SubjectHoldReleased",
				subject: target.subject,
				reason: options.reason,
				actor: options.actor,
			}
		: {
				_tag: "SubjectHoldReleased",
				subject: target.aggregate[1],
				aggregateType: target.aggregate[0],
				aggregateId: target.aggregate[1],
				reason: options.reason,
				actor: options.actor,
			};

/** What a `correct` call addresses, without the replacement value. */
export const correctionTarget = (options: CorrectOptions): CorrectionTarget =>
	"category" in options
		? { category: options.category }
		: { eventId: options.eventId, path: options.path };

/** The `SubjectCorrected` marker as it is appended: never holds the value. */
export const correctedMarker = (
	subject: string,
	options: CorrectOptions,
): SubjectCorrectedEvent => ({
	_tag: "SubjectCorrected",
	subject,
	target: correctionTarget(options),
	reason: options.reason ?? "",
	actor: options.actor ?? "system",
});

/** The ledger's row as an entry, its age measured against `now`. */
export const erasureRequestOf = (
	row: {
		readonly subject: string;
		readonly requestedAt: Date;
		readonly forgottenAt: Date | undefined;
		readonly deferredUntil?: Date | undefined;
		readonly heldReason?: string | undefined;
	},
	now: number,
): ErasureRequest => ({
	subject: row.subject,
	status:
		row.forgottenAt !== undefined
			? "done"
			: row.heldReason !== undefined
				? "held"
				: row.deferredUntil !== undefined
					? "deferred"
					: "open",
	requestedAt: row.requestedAt.toISOString(),
	deferredUntil: row.deferredUntil?.toISOString(),
	forgottenAt: row.forgottenAt?.toISOString(),
	// Only while held: an entry otherwise holds its id and dates alone.
	...(row.heldReason === undefined ? {} : { heldReason: row.heldReason }),
	age: Duration.millis(
		Math.max(
			0,
			(row.forgottenAt?.getTime() ?? now) - row.requestedAt.getTime(),
		),
	),
});

/**
 * Throws for a source with declared fields and no protection: its events
 * would read in the clear whatever `forget` destroyed, and nothing would
 * hold off a write of them after the marker. A declaration the walk refuses
 * counts as declared.
 */
export const refuseUnprotectedSources = (
	sources: ReadonlyArray<EventSource<any, any>>,
): void => {
	for (const source of sources) {
		if (source.protect !== undefined) continue;

		const declared = (() => {
			try {
				return (
					declaredPersonalFields(source.events, { subject: source.subject })
						.length > 0
				);
			} catch {
				return true;
			}
		})();

		if (declared) {
			throw new Error(
				`${source.aggregateType} declares personal fields and is not protected: forget can neither erase nor hold off its data; give it protect: encrypted() or keptApart()`,
			);
		}
	}
};

/** What one subject's keys are, for the verification. */
export interface SubjectKeyEvidence {
	/** Every key id the subject ever had, destroyed ones among them. */
	readonly keyIds: ReadonlySet<string>;
	readonly destroyed: boolean;
}

const sealedKeyId = (value: Schema.Json): string | undefined => {
	if (typeof value !== "string" || !value.startsWith(protectedValuePrefix)) {
		return undefined;
	}

	const parsed = parseProtectedValue(value);

	return typeof parsed === "string" ? undefined : parsed.keyId;
};

/**
 * What an event still holds of the subject, read off its stored payload at
 * the paths the index names as the subject's: a value sealed under one of
 * the subject's destroyed keys is gone, as is an absent or null one; a value
 * sealed under a key still alive, or under a key that is not the subject's,
 * or in the clear, is not. The source's protection today says nothing of an
 * event written before it.
 */
export const eventRemainder = (
	payload: Schema.Json,
	paths: ReadonlyArray<string>,
	keys: SubjectKeyEvidence,
): RemainderReason | undefined => {
	for (const path of paths) {
		for (const value of valuesAtSubjectPath(payload, path)) {
			if (value === null) continue;

			const keyId = sealedKeyId(value);

			if (keyId === undefined || !keys.keyIds.has(keyId)) return "readable";

			if (!keys.destroyed) return "key-alive";
		}
	}

	return undefined;
};

const jsonEqual = (a: Schema.Json, b: Schema.Json): boolean => {
	if (a === b) return true;

	if (Array.isArray(a)) {
		return (
			Array.isArray(b) &&
			a.length === b.length &&
			a.every((item, index) => jsonEqual(item, b[index]!))
		);
	}

	if (
		typeof a !== "object" ||
		typeof b !== "object" ||
		a === null ||
		b === null ||
		Array.isArray(b)
	) {
		return false;
	}

	const aKeys = Object.keys(a);
	const bRecord = b as Record<string, Schema.Json>;

	return (
		aKeys.length === Object.keys(b).length &&
		aKeys.every(
			(key) =>
				Object.hasOwn(b, key) &&
				jsonEqual((a as Record<string, Schema.Json>)[key]!, bRecord[key]!),
		)
	);
};

interface SnapshotField {
	readonly path: string;
	readonly subject: PersonalSubject;
	/** The erased value as the codec writes it; undefined when it cannot be read. */
	readonly erased: Schema.Json | undefined;
}

const snapshotPlans = new WeakMap<object, ReadonlyArray<SnapshotField>>();

const snapshotFieldsOf = (codec: Schema.Top): ReadonlyArray<SnapshotField> => {
	const cached = snapshotPlans.get(codec);

	if (cached !== undefined) return cached;

	const fields = declaredPersonalFields(codec, {
		subject: aggregateSubject,
	}).map((field): SnapshotField => {
		const erased = (() => {
			if (field.transformedAt !== undefined) return undefined;

			try {
				return Schema.encodeUnknownSync(
					Schema.toCodecJson(field.schema as Schema.Codec<unknown, unknown>),
				)(field.erased) as Schema.Json;
			} catch {
				return undefined;
			}
		})();

		return { path: field.path, subject: field.subject, erased };
	});

	snapshotPlans.set(codec, fields);

	return fields;
};

const sealedAnywhere = (
	value: Schema.Json,
	keyIds: ReadonlySet<string>,
): boolean => {
	if (typeof value === "string") {
		const keyId = sealedKeyId(value);

		return keyId !== undefined && keyIds.has(keyId);
	}

	if (Array.isArray(value)) {
		return value.some((item) => sealedAnywhere(item, keyIds));
	}

	if (typeof value === "object" && value !== null) {
		return Object.values(value).some((item) =>
			sealedAnywhere(item as Schema.Json, keyIds),
		);
	}

	return false;
};

/**
 * What a snapshot of one of the subject's aggregates still holds of the
 * subject. `forget` deleted them all, so one found later was written since —
 * by a load, which writes the erased values — or put back. A value sealed
 * under one of the subject's keys anywhere in it is ciphertext that outlives
 * its cipher; at the subject's declared fields, a value that is neither its
 * erased value nor null is readable. Without the snapshot's codec nothing
 * can be told, and it is reported.
 */
export const snapshotRemainder = (
	payload: Schema.Json,
	aggregateId: string,
	subject: string,
	codec: Schema.Top | undefined,
	keys: SubjectKeyEvidence,
): RemainderReason | undefined => {
	if (sealedAnywhere(payload, keys.keyIds)) return "sealed";

	if (codec === undefined || !Predicate.isObject(payload)) {
		return "unverifiable";
	}

	const fields = (() => {
		try {
			return snapshotFieldsOf(codec);
		} catch {
			return undefined;
		}
	})();

	if (fields === undefined) return "unverifiable";

	for (const field of fields) {
		const owner = isAggregateSubject(field.subject)
			? aggregateId
			: (payload as Record<string, unknown>)[field.subject];

		if (owner !== subject) continue;

		for (const value of valuesAtSubjectPath(payload, field.path)) {
			if (value === null) continue;

			if (field.erased === undefined) return "unverifiable";

			if (jsonEqual(value, field.erased)) continue;

			return sealedKeyId(value) === undefined ? "readable" : "sealed";
		}
	}

	return undefined;
};

/** A snapshot's codec, by aggregate type, from the sources that state one. */
export const snapshotCodecs = (
	sources: ReadonlyArray<ErasureSource>,
): ReadonlyMap<string, Schema.Top> =>
	new Map(
		sources.flatMap((source) =>
			source.snapshots === undefined
				? []
				: [[source.aggregateType, source.snapshots.codec] as const],
		),
	);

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

/**
 * An inline projection's `correct` that fails takes the whole `correct` back;
 * what it failed with is told as a `DataError`, the one error `correct` has.
 */
export const inlineCorrectFailed =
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
						`Projection ${projection} failed to correct ${subject}`,
						error,
					),
		);

/**
 * Refused until the subject index covers the whole log for every declared
 * source, under the declarations it has now: events of a source left out of
 * the sweep, or written before a field was declared, would be found by
 * nothing, and `verifyForgotten` would answer for them with an empty
 * remainder.
 */
export const uncoveredIndex = (
	subjectsTable: string,
	install: string,
	aggregateTypes: ReadonlyArray<string>,
): DataError =>
	storageError(
		`The subject index ${subjectsTable} is not known to cover the log for ${aggregateTypes.join(", ")} under its current declarations: run ${install}({ sources }), which indexes what was written before them`,
		undefined,
	);

/** Whether a source's events can hold declared data: only those are indexed. */
export const declaresFields = (source: EventSource<any, any>): boolean => {
	try {
		return (
			declaredPersonalFields(source.events, { subject: source.subject })
				.length > 0
		);
	} catch {
		return false;
	}
};

/**
 * What a source's coverage is recorded under: its schema version and the
 * event, path and subject of every field it declares. Declaring a field, or
 * moving to a new schema version, changes it, and the source is swept again
 * before `forget` takes it as covered.
 */
export const coverageFingerprint = (source: EventSource<any, any>): string =>
	JSON.stringify({
		schemaVersion: source.schemaVersion,
		fields: declaredPersonalFields(source.events, { subject: source.subject })
			.map((field) =>
				JSON.stringify([
					field.event,
					field.path,
					isAggregateSubject(field.subject) ? null : field.subject,
				]),
			)
			.toSorted(),
	});

/** Each declared source, with the fingerprint its coverage must be under. */
export const coverageOf = (
	sources: ReadonlyArray<ErasureSource>,
): ReadonlyArray<{
	readonly source: ErasureSource;
	readonly fingerprint: string;
}> =>
	sources
		.filter(declaresFields)
		.map((source) => ({ source, fingerprint: coverageFingerprint(source) }));

/** The aggregate types not covered under their current declarations. */
export const uncoveredTypes = (
	expected: ReadonlyArray<{
		readonly source: ErasureSource;
		readonly fingerprint: string;
	}>,
	recorded: ReadonlyArray<{
		readonly aggregate_type: string;
		readonly fingerprint: string;
	}>,
): ReadonlyArray<string> => {
	const covered = new Set(
		recorded.map((row) =>
			JSON.stringify([row.aggregate_type, row.fingerprint]),
		),
	);

	return [
		...new Set(
			expected
				.filter(
					(entry) =>
						!covered.has(
							JSON.stringify([entry.source.aggregateType, entry.fingerprint]),
						),
				)
				.map((entry) => entry.source.aggregateType),
		),
	];
};

/**
 * A stored payload as the source's current declarations read it: upcast from
 * the schema version it was written at, since they name where a field lives
 * now. Fails for an event no upcaster brings up.
 */
export const currentPayload = (
	source: EventSource<any, any>,
	eventType: string,
	schemaVersion: number,
	payload: Schema.Json,
): Result.Result<Schema.Json, DataError> =>
	schemaVersion === source.schemaVersion
		? Result.succeed(payload)
		: upcast(
				source.upcasters ?? {},
				eventType,
				schemaVersion,
				source.schemaVersion,
				payload,
			);

/**
 * The subjects of a stored event by the source's current declarations, with
 * their paths in the payload as it reads once upcast: how the index records
 * an event the sweep finds, whatever version it was written at.
 */
export const storedEventSubjects = (
	source: EventSource<any, any>,
	row: {
		readonly eventType: string;
		readonly schemaVersion: number;
		readonly payload: Schema.Json;
		readonly aggregateId: string;
	},
): Result.Result<ReadonlyArray<EventSubject>, DataError> =>
	Result.map(
		currentPayload(source, row.eventType, row.schemaVersion, row.payload),
		(payload) =>
			subjectsOfEvent({
				events: source.events,
				subject: source.subject,
				eventType: row.eventType,
				payload,
				aggregateId: row.aggregateId,
			}),
	);

/**
 * `eventRemainder` over an event as it is stored: the index's paths are in
 * the payload once upcast, so it is read that way, and one no upcaster
 * brings up cannot be told.
 */
export const storedEventRemainder = (
	source: EventSource<any, any> | undefined,
	row: {
		readonly eventType: string;
		readonly schemaVersion: number;
		readonly payload: Schema.Json;
	},
	paths: ReadonlyArray<string>,
	keys: SubjectKeyEvidence,
): RemainderReason | undefined => {
	if (source === undefined) return eventRemainder(row.payload, paths, keys);

	const payload = currentPayload(
		source,
		row.eventType,
		row.schemaVersion,
		row.payload,
	);

	return Result.isFailure(payload)
		? "unverifiable"
		: eventRemainder(payload.success, paths, keys);
};
