import { Effect, type Schema } from "effect";
import type { BatchStatement, StoredEvent } from "./stored";
import { type DataError, storageError } from "./types";

/**
 * What an event's payload belongs to, as a transform is given it. The id is
 * the event's own, minted before the payload is encoded, so what a transform
 * writes beside the event can be bound to it.
 */
export interface EventPayloadContext {
	readonly kind: "event";
	readonly aggregateType: string;
	readonly aggregateId: string;
	readonly eventType: string;
	/** The version the payload was, or is being, written at: before upcasting. */
	readonly schemaVersion: number;
	readonly eventId: string;
}

/** What a snapshot's payload belongs to: a snapshot has no event id. */
export interface SnapshotPayloadContext {
	readonly kind: "snapshot";
	readonly aggregateType: string;
	readonly aggregateId: string;
	/** The snapshot codec's schema version. */
	readonly schemaVersion: number;
	/** The aggregate's version the snapshot holds. */
	readonly version: number;
}

export type PayloadContext = EventPayloadContext | SnapshotPayloadContext;

/**
 * What `decode` answers when the payload's subject has been forgotten: its
 * key is gone, so nothing can read it again. `load` then fails with
 * `SubjectForgotten`, and a projection skips the event.
 */
export const forgotten: unique symbol = Symbol.for(
	"@lemol/framework/core/forgotten",
);

export type Forgotten = typeof forgotten;

export const isForgotten = (value: unknown): value is Forgotten =>
	value === forgotten;

export const erasedFieldsTag: unique symbol = Symbol.for(
	"@lemol/framework/core/ErasedFields",
);

/**
 * A payload some of whose fields read as erased: their key is gone, and the
 * transform put each field's erased value in its place. `erased` names their
 * labels, so a handler can tell an erased `""` from a real one.
 */
export interface ErasedFields {
	readonly _tag: typeof erasedFieldsTag;
	readonly payload: Schema.Json;
	readonly erased: ReadonlyArray<string>;
}

/** What a transform's `decode` answers. */
export type DecodedPayload = Schema.Json | Forgotten | ErasedFields;

/** The payload, marked with the labels that read as erased, if any did. */
export const erasedPayload = (
	payload: Schema.Json,
	erased: ReadonlyArray<string>,
): Schema.Json | ErasedFields =>
	erased.length === 0
		? payload
		: { _tag: erasedFieldsTag, payload, erased: [...new Set(erased)] };

export const isErasedFields = (value: unknown): value is ErasedFields =>
	(value as { readonly _tag?: unknown } | null)?._tag === erasedFieldsTag;

/**
 * What a decoder answered, as a payload and the labels erased in it, or
 * `undefined` where the subject is forgotten.
 */
export const readablePayload = (
	decoded: DecodedPayload,
):
	| { readonly payload: Schema.Json; readonly erased: ReadonlyArray<string> }
	| undefined => {
	if (isForgotten(decoded)) return undefined;

	if (isErasedFields(decoded)) {
		return { payload: decoded.payload, erased: decoded.erased };
	}

	return { payload: decoded, erased: [] };
};

/**
 * The stored event with its payload decoded: `erased` is set only when some
 * label read as erased, so an event with none is as it was.
 */
export const withDecodedPayload = <S extends StoredEvent>(
	stored: S,
	payload: Schema.Json,
	erased: ReadonlyArray<string>,
): S =>
	erased.length === 0 ? { ...stored, payload } : { ...stored, payload, erased };

/** One event's payload, as `decodeMany` is given it. */
export interface PayloadEntry {
	readonly payload: Schema.Json;
	readonly context: EventPayloadContext;
}

/** One payload of a load, as `decodeLoad` is given it: a snapshot beside its tail. */
export interface LoadEntry {
	readonly payload: Schema.Json;
	readonly context: PayloadContext;
}

/** One payload of a load, as `decodeLoad` is given it: a snapshot beside its tail. */
export type SyncLoadEntry = LoadEntry;

/**
 * What a batch transform's `encode` answers: the payload to store, and the
 * statements to commit beside it — a key, a value kept apart, an index row.
 */
export interface BatchEncodedPayload {
	readonly payload: Schema.Json;
	/**
	 * Run in the append's batch, after the event's own insert, so they can
	 * refer to its row; for a snapshot, in the batch that writes it. They
	 * commit with it or not at all, and a statement that fails refuses the
	 * whole batch.
	 */
	readonly statements?: ReadonlyArray<BatchStatement> | undefined;
	/**
	 * After a batch holding `statements` was refused, says whether a change
	 * that landed first explains it: fails with the precise error when it
	 * does, and succeeds when it does not, so the batch failure stands. A
	 * store runs each answer's recheck in order and keeps the first failure.
	 */
	readonly recheck?: (() => Effect.Effect<void, DataError>) | undefined;
}

/**
 * `PayloadTransform` for a SQLite reached asynchronously, D1 among them.
 * There is no transaction for `encode` to write in: it reads what it needs
 * and answers the payload with the statements to add to the append's batch.
 * Decoding is the same as everywhere else, so the repository's config still
 * serves as a projection's source.
 */
export interface BatchPayloadTransform extends PayloadDecoder {
	readonly encode: (
		payload: Schema.Json,
		context: PayloadContext,
	) => Effect.Effect<BatchEncodedPayload | Forgotten, DataError>;
	/**
	 * Every event of an append at once, so keys or rows prepared before the
	 * batch are prepared once per subject and their statements emitted once.
	 * Answers in the order given, one result per entry.
	 */
	readonly encodeMany?:
		| ((
				entries: ReadonlyArray<PayloadEntry>,
		  ) => Effect.Effect<
				ReadonlyArray<BatchEncodedPayload | Forgotten>,
				DataError
		  >)
		| undefined;
	/**
	 * A load's snapshot followed by its tail, so one key scope covers both:
	 * a bound protection implements it, and a store calls it on the
	 * transform. Handwritten callbacks leave it out and keep `decode` + `decodeMany`.
	 */
	readonly decodeLoad?:
		| ((
				entries: ReadonlyArray<LoadEntry>,
		  ) => Effect.Effect<ReadonlyArray<DecodedPayload>, DataError>)
		| undefined;
}

/**
 * Rewrites a payload on its way into the store and back: field encryption
 * under a subject's key, values kept apart from the log, an index row.
 *
 * `encode` runs after the codec and `decode` before the upcasters, so an
 * upcaster sees what the codec wrote at the event's own schema version. A
 * snapshot goes through the same transform: it holds decoded state, and a
 * forgotten subject must not stay readable there.
 *
 * On Postgres `encode` runs in the append's transaction: a row it writes
 * through the client commits with the event, or not at all. Capture the
 * client when the transform is made; the transaction travels with the effect.
 *
 * A snapshot is written by a load, so its `encode` must not make what it
 * seals with unless the key store refuses a key to a forgotten subject
 * atomically, as `SubjectKeys` does: a load that raced the subject's
 * forgetting would make it readable again. Seal with what is there, and
 * answer `forgotten` when it is gone: the snapshot is not written and the
 * load fails with `SubjectForgotten`. An event's `encode` that answers
 * `forgotten` refuses the append the same way.
 *
 * A transform that erases field by field, as `encrypted()` does, answers
 * `forgotten` only to refuse an event that would write a forgotten subject's
 * field. Reading, it hands back the payload with the erased values in place
 * and their labels beside it (`erasedPayload`), and nothing fails; a
 * snapshot it writes holds the erased values in the clear.
 */
export interface PayloadTransform extends PayloadDecoder {
	readonly encode: (
		payload: Schema.Json,
		context: PayloadContext,
	) => Effect.Effect<Schema.Json | Forgotten, DataError>;
}

/**
 * The reading half of a transform: all a projection needs, and the same on
 * every store whose transform can wait for an `Effect`, whatever its
 * `encode` answers.
 */
export interface PayloadDecoder {
	/**
	 * The name a policy requires this transform by, as it requires
	 * `encrypted`: give one where it is wired. `none`, `either` and
	 * `unnamed` are a policy's own words and cannot be a name.
	 */
	readonly name?: string | undefined;
	readonly decode: (
		payload: Schema.Json,
		context: PayloadContext,
	) => Effect.Effect<DecodedPayload, DataError>;
	/**
	 * Every event of a load or of a reader's page at once, so a transform
	 * that looks something up does so with one query. Answers in the order
	 * given, one result per entry. Without it, `decode` runs per event.
	 * Snapshots always go through `decode`.
	 */
	readonly decodeMany?:
		| ((
				entries: ReadonlyArray<PayloadEntry>,
		  ) => Effect.Effect<ReadonlyArray<DecodedPayload>, DataError>)
		| undefined;
}

/** A transform that completes synchronously inside a SQLite transaction. */
export interface SyncPayloadTransform extends SyncPayloadDecoder {
	readonly encode: (
		payload: Schema.Json,
		context: PayloadContext,
	) => Schema.Json | Forgotten;
}

/** `PayloadDecoder`, for a store whose reads cannot wait for an `Effect`. */
export interface SyncPayloadDecoder {
	/**
	 * The name a policy requires this transform by, as it requires
	 * `encrypted`: give one where it is wired. `none`, `either` and
	 * `unnamed` are a policy's own words and cannot be a name.
	 */
	readonly name?: string | undefined;
	readonly decode: (
		payload: Schema.Json,
		context: PayloadContext,
	) => DecodedPayload;
	/**
	 * Every event of a load or of a reader's page at once, in the order
	 * given: only event entries, never the snapshot, which always goes
	 * through `decode`.
	 */
	readonly decodeMany?:
		| ((entries: ReadonlyArray<PayloadEntry>) => ReadonlyArray<DecodedPayload>)
		| undefined;
	/**
	 * A load's snapshot followed by its tail, so one key scope covers both:
	 * a bound protection implements it, and a store calls it on the
	 * transform. Handwritten callbacks leave it out and keep the contract
	 * above.
	 */
	readonly decodeLoad?:
		| ((entries: ReadonlyArray<SyncLoadEntry>) => ReadonlyArray<DecodedPayload>)
		| undefined;
}

const dataTags: ReadonlySet<unknown> = new Set([
	"ConcurrencyConflict",
	"SerializationError",
	"StorageError",
	"ConstraintViolation",
	"StreamDeleted",
	"LifecycleMigrationRequired",
	"SubjectForgotten",
	"AccessNotDeclared",
	"ProcessingRestricted",
]);

const isDataError = (error: unknown): error is DataError =>
	typeof error === "object" &&
	error !== null &&
	"_tag" in error &&
	dataTags.has((error as { readonly _tag: unknown })._tag);

const lift = <A>(
	run: () => A | Effect.Effect<A, DataError>,
): Effect.Effect<A, DataError> =>
	Effect.flatMap(
		Effect.try({
			try: run,
			catch: (error) => {
				if (isDataError(error)) return error;

				throw error;
			},
		}),
		(value) => (Effect.isEffect(value) ? value : Effect.succeed(value)),
	);

/** Lift synchronous callbacks lazily, so they run where the effect runs. */
export const effectPayloadDecoder = (
	decoder: PayloadDecoder | SyncPayloadDecoder,
): PayloadDecoder => ({
	decode: (payload, context) => lift(() => decoder.decode(payload, context)),
	...(decoder.decodeMany === undefined
		? {}
		: {
				decodeMany: (entries: ReadonlyArray<PayloadEntry>) =>
					lift(() => decoder.decodeMany!(entries)),
			}),
});

/** `effectPayloadDecoder`, with `encode` lifted as well. */
export const effectPayloadTransform = (
	transform: PayloadTransform | SyncPayloadTransform,
): PayloadTransform => ({
	encode: (payload, context) => lift(() => transform.encode(payload, context)),
	...effectPayloadDecoder(transform),
});

/**
 * The payload's subject was forgotten: its events, or its snapshot, can no
 * longer be read. Nothing was rewritten; the key that read them is gone.
 */
export interface SubjectForgotten {
	readonly _tag: "SubjectForgotten";
	readonly message: string;
	readonly aggregateType: string;
	readonly aggregateId: string;
	/** The event that could not be read; absent for a snapshot. */
	readonly eventId: string | undefined;
}

export const subjectForgotten = (
	aggregateType: string,
	aggregateId: string,
	eventId?: string,
): SubjectForgotten => ({
	_tag: "SubjectForgotten",
	message:
		eventId === undefined
			? `The snapshot of ${aggregateType} ${aggregateId} belongs to a forgotten subject`
			: `Event ${eventId} of ${aggregateType} ${aggregateId} belongs to a forgotten subject`,
	aggregateType,
	aggregateId,
	eventId,
});

export const isSubjectForgotten = (error: unknown): error is SubjectForgotten =>
	(error as { readonly _tag?: unknown } | null)?._tag === "SubjectForgotten";

export const eventPayloadContext = (
	stored: StoredEvent,
): EventPayloadContext => ({
	kind: "event",
	aggregateType: stored.aggregateType,
	aggregateId: stored.aggregateId,
	eventType: stored.eventType,
	schemaVersion: stored.schemaVersion,
	eventId: stored.eventId,
});

/**
 * Each event's payload as it was before `encode`, in the order given, or
 * `undefined` where its subject is forgotten. One `decodeMany` for all of
 * them when the transform has it; none at all for an empty list. Without a
 * transform, the events come back as they are.
 */
export const decodePayloads = <S extends StoredEvent>(
	transform: PayloadDecoder | undefined,
	events: ReadonlyArray<S>,
): Effect.Effect<ReadonlyArray<S | undefined>, DataError> => {
	if (transform === undefined || events.length === 0) {
		return Effect.succeed(events);
	}

	const entries = events.map((stored): PayloadEntry => ({
		payload: stored.payload,
		context: eventPayloadContext(stored),
	}));

	const decoded: Effect.Effect<
		ReadonlyArray<DecodedPayload>,
		DataError
	> = transform.decodeMany === undefined
		? Effect.forEach(entries, (entry) =>
				transform.decode(entry.payload, entry.context),
			)
		: Effect.flatMap(transform.decodeMany(entries), (payloads) =>
				payloads.length === entries.length
					? Effect.succeed(payloads)
					: Effect.fail(
							storageError(
								`decodeMany answered ${payloads.length} payloads for ${entries.length} events`,
								undefined,
							),
						),
			);

	return Effect.map(decoded, (payloads) =>
		events.map((stored, index) => {
			const readable = readablePayload(payloads[index] as DecodedPayload);

			return readable === undefined
				? undefined
				: withDecodedPayload(stored, readable.payload, readable.erased);
		}),
	);
};

/**
 * Runs `encode`, and fails with `SubjectForgotten` where it answers
 * `forgotten`: a snapshot of a subject forgotten meanwhile, or an append the
 * transform refuses.
 */
export const encodePayload = (
	transform: PayloadTransform,
	payload: Schema.Json,
	context: PayloadContext,
): Effect.Effect<Schema.Json, DataError> =>
	Effect.flatMap(transform.encode(payload, context), (encoded) =>
		isForgotten(encoded)
			? Effect.fail(
					subjectForgotten(
						context.aggregateType,
						context.aggregateId,
						context.kind === "event" ? context.eventId : undefined,
					),
				)
			: Effect.succeed(encoded),
	);
