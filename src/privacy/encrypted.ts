import {
	AllowRestricted,
	type BatchEncodedPayload,
	type BatchPayloadTransform,
	type BatchProtection,
	type BatchStatement,
	type DataError,
	type DecodedPayload,
	type Forgotten,
	type LoadEntry,
	type PayloadContext,
	type PayloadEntry,
	type PayloadTransform,
	type SyncBatchProtection,
	type SyncPayloadTransform,
	type ProtectionTarget,
	aggregateSubject,
	erasedPayload,
	forgotten,
	processingRestricted,
	serializationError,
	storageError,
} from "@lemol/framework/core";
import { Effect, Result, type Schema } from "effect";
import {
	AccessLog,
	type OpenedData,
	currentAccessLog,
	provideCallerAccess,
} from "./access";
import {
	type FieldCipher,
	type FieldCipherError,
	type SyncFieldCipher,
	defaultFieldCipher,
	isSyncFieldCipher,
} from "./cipher";
import {
	BatchSubjectKeys,
	type PreparedBatchKey,
	type SubjectKey,
	type SubjectForgotten,
	SubjectKeys,
	SyncSubjectKeys,
} from "./keys";
import type { KeyWrapError } from "./keywrap";
import {
	type Location,
	type Plan,
	type PlannedField,
	builtAccessLog,
	describe,
	fieldsFor,
	locate,
	planOf,
	prefixedStrings,
	sameLocation,
	setAt,
	subjectOf,
} from "./plan";
import {
	type ProtectedValue,
	associatedDataOf,
	bytesJson,
	formatProtectedValue,
	isWritableKeyId,
	jsonBytes,
	parseProtectedValue,
	protectedValuePrefix,
} from "./protected-value";

const protectedStrings = (payload: Schema.Json) =>
	prefixedStrings(payload, protectedValuePrefix);

const keyWrapFailed = (error: KeyWrapError): DataError =>
	storageError("Failed to unwrap a subject key", error);

const cipherFailed =
	(label: string, context: PayloadContext) =>
	(error: FieldCipherError): DataError =>
		serializationError(
			`Protected field ${label} of ${describe(context)} failed to authenticate`,
			error,
		);

/** What a transform needs of the keys: `SubjectKeys`, or the synchronous pair lifted. */
type TransformKeys = Pick<
	SubjectKeys,
	"keyFor" | "open" | "subjectOf" | "isRestricted"
>;

/**
 * Whose a protected value is, from the declarations, for keys that cannot
 * say: the field declared at its place, else the aggregate.
 */
const plannedSubjectAt = (
	plan: Plan | undefined,
	payload: Schema.Json,
	context: PayloadContext,
	at: Location,
): string => {
	if (plan !== undefined) {
		for (const field of fieldsFor(plan, payload)) {
			const placed = locate(payload, field.steps).some((each) =>
				sameLocation(each.at, at),
			);

			if (!placed) continue;

			const subject = subjectOf(field, payload, context);

			if (subject !== undefined) return subject;
		}
	}

	return context.aggregateId;
};

export interface EncryptedOptions {
	/** The cipher; `defaultFieldCipher()` when omitted. */
	readonly cipher?: FieldCipher | undefined;
}

/**
 * Each declared field stored encrypted under its subject's key, and read as
 * its erased value once that key is destroyed: a repository's `protect`.
 *
 * Writing, after the codec, replaces each declared field's JSON with a
 * string that describes itself — see `ProtectedValue` — sealed with
 * AES-256-GCM under the key `SubjectKeys` holds for the field's subject. An
 * event that writes a forgotten subject's field is refused with
 * `SubjectForgotten`; a snapshot writes that field's erased value in the
 * clear. A string in the payload that reads as a protected value and was not
 * sealed here is refused, so a value someone typed cannot make a stream
 * unreadable.
 *
 * Reading, before the upcasters, opens every protected value wherever it is,
 * with no schema: a field an upcaster since moved reads the same. A value
 * whose key is gone becomes the erased value it carries, and its label is
 * reported; a value that fails to authenticate is an error, never an
 * erasure. A page opens each key it names once.
 *
 * What stays in the clear: the aggregate's id, the event's type, its
 * metadata, its tags, and every undeclared field.
 */
/**
 * A cipher with the synchronous face builds a synchronous protection, for a
 * synchronous SQLite transaction or projection; an asynchronous-only cipher
 * builds an effectful one, which a synchronous store must refuse. The
 * default cipher is synchronous where `node:crypto` exists.
 */
export function encrypted(options?: {
	readonly cipher?: SyncFieldCipher | undefined;
}): SyncBatchProtection<
	SubjectKeys,
	SyncSubjectKeys,
	SubjectKeys | BatchSubjectKeys
>;
export function encrypted(options: {
	readonly cipher: FieldCipher;
}): BatchProtection<SubjectKeys, SubjectKeys | BatchSubjectKeys>;
export function encrypted(
	options?: EncryptedOptions,
): BatchProtection<SubjectKeys, SubjectKeys | BatchSubjectKeys>;
export function encrypted(
	options: EncryptedOptions = {},
):
	| SyncBatchProtection<
			SubjectKeys,
			SyncSubjectKeys,
			SubjectKeys | BatchSubjectKeys
	  >
	| BatchProtection<SubjectKeys, SubjectKeys | BatchSubjectKeys> {
	const requested = options.cipher ?? defaultFieldCipher();
	const syncCapable = isSyncFieldCipher(requested);

	return {
		_tag: "Protection",
		name: "encrypted",
		bind: (target: ProtectionTarget) => {
			const events = planOf(target.events, target.subject ?? aggregateSubject);
			const snapshots =
				target.snapshots === undefined
					? undefined
					: planOf(target.snapshots, aggregateSubject);

			const cipher = requested;

			const syncTransform = !syncCapable
				? undefined
				: Effect.gen(function* () {
						const keys = yield* Effect.service(SyncSubjectKeys);
						const built = yield* builtAccessLog;
						const syncCipher = cipher as SyncFieldCipher;
						const effectKeys = {
							keyFor: (subject: string) =>
								Effect.try({
									try: () => keys.keyFor(subject),
									catch: (error) =>
										error as SubjectForgotten | KeyWrapError | DataError,
								}),
							open: (id: string, version: number) =>
								Effect.try({
									try: () => keys.open(id, version),
									catch: (error) =>
										error as SubjectForgotten | KeyWrapError | DataError,
								}),
							...(keys.subjectOf === undefined
								? {}
								: {
										subjectOf: (id: string, version: number) =>
											Effect.sync(() => keys.subjectOf!(id, version)),
									}),
							...(keys.isRestricted === undefined
								? {}
								: {
										isRestricted: (subject: string) =>
											Effect.try({
												try: () => keys.isRestricted!(subject),
												catch: (error) => error as DataError,
											}),
									}),
						};

						const effectCipher: FieldCipher = {
							...cipher,
							seal: (key, data, aad) =>
								Effect.try({
									try: () => syncCipher.sealSync!(key, data, aad),
									catch: (error) => error as FieldCipherError,
								}),
							open: (key, data, aad) =>
								Effect.try({
									try: () => syncCipher.openSync!(key, data, aad),
									catch: (error) => error as FieldCipherError,
								}),
						};

						const transform = makeTransform(
							effectKeys,
							effectCipher,
							events,
							snapshots,
							built,
						);

						// The reader and the kind of read are the calling fiber's:
						// the effect runs on a fiber of its own.
						const run = <A>(effect: Effect.Effect<A, DataError>): A => {
							const result = Effect.runSync(
								Effect.result(provideCallerAccess(effect)),
							);

							if (Result.isFailure(result)) throw result.failure;

							return result.success;
						};

						return {
							encode: (payload, context) =>
								run(transform.encode(payload, context)),
							decode: (payload, context) =>
								run(transform.decode(payload, context)),
							decodeMany: (entries) => run(transform.decodeMany!(entries)),
							// The snapshot and the tail share one key scope: one
							// open per key they name together.
							decodeLoad: (entries) => run(transform.decodeMany(entries)),
						} satisfies SyncPayloadTransform;
					});

			const transform = Effect.gen(function* () {
				const keys = yield* Effect.service(SubjectKeys);

				return makeTransform(
					keys,
					cipher,
					events,
					snapshots,
					yield* builtAccessLog,
				);
			});

			const batchTransform = Effect.gen(function* () {
				const keys = yield* Effect.service(SubjectKeys);
				const batchKeys = yield* Effect.service(BatchSubjectKeys);

				return makeBatchTransform(
					keys,
					batchKeys,
					cipher,
					events,
					snapshots,
					yield* builtAccessLog,
				);
			});

			// The effectful face, whatever the cipher: an effect projection with
			// an asynchronous-only cipher keeps working even when synchronous
			// keys are in scope. The synchronous face is `syncTransform`, which a
			// synchronous store or projection selects itself; it is absent here
			// when the cipher cannot back it.
			const projectionTransform = transform;

			return syncTransform === undefined
				? { transform, batchTransform, projectionTransform }
				: { transform, syncTransform, batchTransform, projectionTransform };
		},
	};
}

const sealLocated = (
	payload: Schema.Json,
	context: PayloadContext,
	located: ReadonlyArray<{
		readonly field: PlannedField;
		readonly at: Location;
		readonly value: Schema.Json;
	}>,
	keyBySubject: ReadonlyMap<string, SubjectKey | undefined>,
	cipher: FieldCipher,
): Effect.Effect<Schema.Json, DataError> =>
	Effect.gen(function* () {
		let out = structuredClone(payload);

		for (const { field, at, value } of located) {
			const key = keyBySubject.get(subjectOf(field, payload, context)!);

			if (key === undefined) {
				out = setAt(out, at, field.erased);

				continue;
			}

			const header = {
				keyId: key.keyId,
				version: key.version,
				labelSegment: field.labelSegment,
				erasedSegment: field.erasedSegment,
			};

			const sealed = yield* cipher
				.seal(key.key, jsonBytes(value), associatedDataOf(header, at, context))
				.pipe(
					Effect.mapError((error) =>
						serializationError(
							`Failed to seal protected field ${field.label} of ${describe(context)}`,
							error,
						),
					),
				);

			out = setAt(out, at, formatProtectedValue({ ...header, ...sealed }));
		}

		return out;
	});

const makeBatchTransform = (
	keys: TransformKeys,
	batchKeys: BatchSubjectKeys,
	cipher: FieldCipher,
	events: Plan,
	snapshots: Plan | undefined,
	built: AccessLog | undefined,
): BatchPayloadTransform => {
	const base = makeTransform(keys, cipher, events, snapshots, built);

	const encodeOne = (
		payload: Schema.Json,
		context: PayloadContext,
		preparedBySubject: Map<string, PreparedBatchKey | undefined>,
	): Effect.Effect<BatchEncodedPayload | Forgotten, DataError> =>
		Effect.gen(function* () {
			if (protectedStrings(payload).length > 0) {
				return yield* Effect.fail(
					serializationError(
						`${describe(context)} holds a string that reads as a protected value, and was not sealed here`,
						undefined,
					),
				);
			}

			const plan = context.kind === "event" ? events : snapshots;

			if (plan === undefined) return { payload };

			const located = fieldsFor(plan, payload).flatMap((field) =>
				locate(payload, field.steps).map((each) => ({ field, ...each })),
			);

			if (located.length === 0) return { payload };

			const statements: Array<BatchStatement> = [];
			const allowed = context.kind !== "event" || (yield* AllowRestricted);

			for (const { field } of located) {
				const subject = subjectOf(field, payload, context);

				if (subject === undefined) {
					return yield* Effect.fail(
						serializationError(
							`Protected field ${field.label} of ${describe(context)} names a subject field that holds no id`,
							undefined,
						),
					);
				}

				if (preparedBySubject.has(subject)) {
					if (
						preparedBySubject.get(subject) === undefined &&
						context.kind === "event"
					) {
						return forgotten;
					}

					continue;
				}

				const prepared = yield* batchKeys
					.prepare(subject, { allowRestricted: allowed })
					.pipe(
						Effect.map((key): PreparedBatchKey | undefined => key),
						Effect.catchTag("SubjectForgotten", () =>
							Effect.succeed(undefined),
						),
						Effect.catchTag("KeyWrapError", (error) =>
							Effect.fail(keyWrapFailed(error)),
						),
					);

				if (prepared === undefined && context.kind === "event") {
					return forgotten;
				}

				if (prepared !== undefined && !isWritableKeyId(prepared.keyId)) {
					return yield* Effect.fail(
						storageError(
							"A subject key's id holds characters a protected value cannot carry",
							undefined,
						),
					);
				}

				preparedBySubject.set(subject, prepared);

				if (prepared !== undefined) {
					statements.push(...prepared.statements);
				}
			}

			const out = yield* sealLocated(
				payload,
				context,
				located,
				preparedBySubject,
				cipher,
			);

			return statements.length === 0
				? { payload: out }
				: { payload: out, statements };
		});

	return {
		encode: (payload, context) => encodeOne(payload, context, new Map()),
		encodeMany: (entries) =>
			Effect.gen(function* () {
				const preparedBySubject = new Map<
					string,
					PreparedBatchKey | undefined
				>();

				const encoded: Array<BatchEncodedPayload | Forgotten> = [];

				for (const entry of entries) {
					encoded.push(
						yield* encodeOne(entry.payload, entry.context, preparedBySubject),
					);
				}

				return encoded;
			}),
		decode: base.decode,
		decodeMany: base.decodeMany,
		decodeLoad: base.decodeMany,
	};
};

const makeTransform = (
	keys: TransformKeys,
	cipher: FieldCipher,
	events: Plan,
	snapshots: Plan | undefined,
	built: AccessLog | undefined,
): PayloadTransform & {
	readonly decodeMany: (
		entries: ReadonlyArray<LoadEntry>,
	) => Effect.Effect<ReadonlyArray<DecodedPayload>, DataError>;
} => {
	const encode: PayloadTransform["encode"] = (payload, context) =>
		Effect.gen(function* () {
			if (protectedStrings(payload).length > 0) {
				return yield* Effect.fail(
					serializationError(
						`${describe(context)} holds a string that reads as a protected value, and was not sealed here`,
						undefined,
					),
				);
			}

			const plan = context.kind === "event" ? events : snapshots;

			if (plan === undefined) return payload;

			const located = fieldsFor(plan, payload).flatMap((field) =>
				locate(payload, field.steps).map((each) => ({ field, ...each })),
			);

			if (located.length === 0) return payload;

			const keyBySubject = new Map<string, SubjectKey | undefined>();
			const checkRestricted =
				context.kind === "event" &&
				keys.isRestricted !== undefined &&
				!(yield* AllowRestricted);

			for (const { field } of located) {
				const subject = subjectOf(field, payload, context);

				if (subject === undefined) {
					return yield* Effect.fail(
						serializationError(
							`Protected field ${field.label} of ${describe(context)} names a subject field that holds no id`,
							undefined,
						),
					);
				}

				if (keyBySubject.has(subject)) continue;

				// Check before minting/fetching a key so a restricted never-seen
				// subject is refused without minting a key.
				if (checkRestricted && (yield* keys.isRestricted!(subject))) {
					return yield* Effect.fail(processingRestricted(subject));
				}

				const key = yield* keys.keyFor(subject).pipe(
					Effect.map((key): SubjectKey | undefined => key),
					Effect.catchTag("SubjectForgotten", () => Effect.succeed(undefined)),
					Effect.catchTag("KeyWrapError", (error) =>
						Effect.fail(keyWrapFailed(error)),
					),
				);

				// No key to write under, and minting one would resurrect the
				// subject: the event is refused.
				if (key === undefined && context.kind === "event") return forgotten;

				// Re-check after keyFor (which takes FOR SHARE on subject_keys on
				// Postgres) so a concurrent restrict that won the lock is observed.
				if (checkRestricted && (yield* keys.isRestricted!(subject))) {
					return yield* Effect.fail(processingRestricted(subject));
				}

				if (key !== undefined && !isWritableKeyId(key.keyId)) {
					return yield* Effect.fail(
						storageError(
							"A subject key's id holds characters a protected value cannot carry",
							undefined,
						),
					);
				}

				keyBySubject.set(subject, key);
			}

			return yield* sealLocated(
				payload,
				context,
				located,
				keyBySubject,
				cipher,
			);
		});

	const decodeMany = (
		entries: ReadonlyArray<
			| PayloadEntry
			| { readonly payload: Schema.Json; readonly context: PayloadContext }
		>,
	): Effect.Effect<ReadonlyArray<DecodedPayload>, DataError> =>
		Effect.gen(function* () {
			const parsed: Array<
				ReadonlyArray<{ readonly at: Location; readonly value: ProtectedValue }>
			> = [];

			for (const entry of entries) {
				const values: Array<{
					readonly at: Location;
					readonly value: ProtectedValue;
				}> = [];

				for (const { at, text } of protectedStrings(entry.payload)) {
					const value = parseProtectedValue(text);

					if (typeof value === "string") {
						return yield* Effect.fail(
							serializationError(
								`A protected value in ${describe(entry.context)} is malformed: ${value}`,
								undefined,
							),
						);
					}

					values.push({ at, value });
				}

				parsed.push(values);
			}

			// Each key the page names, opened once; undefined once it is gone.
			// Whose each is comes after `open`, so a service that wraps `open`
			// still sees every read.
			const opened = new Map<
				string,
				| { readonly key: Uint8Array; readonly subject: string | undefined }
				| undefined
			>();

			for (const values of parsed) {
				for (const { value } of values) {
					const name = `${value.keyId}:${value.version}`;

					if (opened.has(name)) continue;

					const key = yield* keys.open(value.keyId, value.version).pipe(
						Effect.map((key): Uint8Array | undefined => key),
						Effect.catchTag("SubjectForgotten", () =>
							Effect.succeed(undefined),
						),
						Effect.catchTag("KeyWrapError", (error) =>
							Effect.fail(keyWrapFailed(error)),
						),
					);

					opened.set(
						name,
						key === undefined
							? undefined
							: {
									key,
									subject:
										keys.subjectOf === undefined
											? undefined
											: yield* keys.subjectOf(value.keyId, value.version),
								},
					);
				}
			}

			const reads: Array<OpenedData> = [];
			const decoded: Array<DecodedPayload> = [];

			for (const [index, entry] of entries.entries()) {
				const values = parsed[index]!;

				if (values.length === 0) {
					decoded.push(entry.payload);

					continue;
				}

				let out = structuredClone(entry.payload);
				const erased: Array<string> = [];

				for (const { at, value } of values) {
					const found = opened.get(`${value.keyId}:${value.version}`);

					if (found === undefined) {
						out = setAt(out, at, value.erased);
						erased.push(value.label);

						continue;
					}

					const subject =
						found.subject ??
						plannedSubjectAt(
							entry.context.kind === "event" ? events : snapshots,
							entry.payload,
							entry.context,
							at,
						);

					reads.push({
						subject,
						what: {
							aggregate: [
								entry.context.aggregateType,
								entry.context.aggregateId,
							],
						},
					});

					const plaintext = yield* cipher
						.open(
							found.key,
							{ nonce: value.nonce, ciphertext: value.ciphertext },
							associatedDataOf(value, at, entry.context),
						)
						.pipe(Effect.mapError(cipherFailed(value.label, entry.context)));

					out = setAt(out, at, bytesJson(plaintext));
				}

				decoded.push(erasedPayload(out, erased));
			}

			// Recorded before anything is handed back: a read whose record
			// cannot be written, or that needs a reader it has not, fails.
			if (reads.length > 0) {
				const log = yield* currentAccessLog(built);

				if (log !== undefined) yield* log.opened(reads);
			}

			return decoded;
		});

	return {
		encode,
		decode: (payload, context) =>
			Effect.map(decodeMany([{ payload, context }]), (decoded) => decoded[0]!),
		decodeMany,
	};
};
