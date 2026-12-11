/**
 * What a consumer under a preset reads a source through when the source
 * states no protection of its own: every form the preset accepts for it,
 * told apart by what each stored value says it is. A consumer cannot know
 * which form the source's repository chose — it may be built before that
 * repository, or on a node where none is built — so it opens each one.
 *
 * @module privacy/reader
 */
import {
	type BoundProtection,
	type DataError,
	type DecodedPayload,
	type PayloadContext,
	type PayloadDecoder,
	type PayloadEntry,
	type PayloadTransform,
	type Protection,
	type ProtectionTarget,
	type SyncPayloadDecoder,
	type SyncPayloadTransform,
	aggregateSubject,
	erasedPayload,
	readablePayload,
	serializationError,
	storageError,
} from "@lemol/framework/core";
import { Effect, Option, type Schema } from "effect";
import {
	KeptValues,
	SyncKeptValues,
	keptApart,
	keptValuePrefix,
} from "./kept-apart";
import {
	type Plan,
	describe,
	fieldsFor,
	locate,
	planOf,
	prefixedStrings,
} from "./plan";
import { protectedValuePrefix } from "./protected-value";

/** The forms a reader knows, in the order it opens them in one payload. */
export const readerForms: ReadonlyArray<string> = ["encrypted", "kept-apart"];

const sealed = (payload: Schema.Json) =>
	prefixedStrings(payload, protectedValuePrefix).length > 0;

/**
 * Whether a declared field of the payload holds a kept reference: only then
 * is it read as kept apart. A string that only looks like one, typed into
 * a field nothing declares, is read as a source that seals its values
 * reads it, and cannot stop a consumer.
 */
const keptAt =
	(plan: Plan) =>
	(payload: Schema.Json): boolean =>
		fieldsFor(plan, payload).some((field) =>
			locate(payload, field.steps).some(
				({ value }) =>
					typeof value === "string" && value.startsWith(keptValuePrefix),
			),
		);

const noValues = (context: PayloadContext, service: string): DataError =>
	storageError(
		`${describe(context)} holds a kept-apart value, and the consumer reading it has no ${service}: provide it where the consumer runs`,
		undefined,
	);

const writes = (context: PayloadContext): DataError =>
	serializationError(
		`${describe(context)} was given to a consumer's reader to write, and a reader only reads`,
		undefined,
	);

/** The second decoder's answer over the first's, their erased labels joined. */
const then = (
	first: DecodedPayload,
	second: (payload: Schema.Json) => DecodedPayload,
): DecodedPayload => {
	const opened = readablePayload(first);

	if (opened === undefined) return first;

	const next = second(opened.payload);
	const read = readablePayload(next);

	if (read === undefined) return next;

	return erasedPayload(read.payload, [...opened.erased, ...read.erased]);
};

interface Decoders<F> {
	readonly sealed: F | undefined;
	readonly kept: F | undefined;
	readonly keptService: string;
	readonly keeps: (payload: Schema.Json) => boolean;
}

/**
 * Hands each payload to the decoder of the form it holds: kept references
 * to the kept-apart one, sealed values to the encrypted one, both to each in
 * turn. A payload with neither goes through the encrypted one where there
 * is one, as a source that takes it reads it.
 */
const readerOf = (decoders: Decoders<PayloadDecoder>): PayloadTransform => {
	const { sealed: sealedDecoder, kept } = decoders;

	const decode = (
		payload: Schema.Json,
		context: PayloadContext,
	): Effect.Effect<DecodedPayload, DataError> => {
		if (!decoders.keeps(payload)) {
			return sealedDecoder === undefined
				? Effect.succeed(payload)
				: sealedDecoder.decode(payload, context);
		}

		if (kept === undefined) {
			return Effect.fail(noValues(context, decoders.keptService));
		}

		if (sealedDecoder === undefined || !sealed(payload)) {
			return kept.decode(payload, context);
		}

		return Effect.flatMap(sealedDecoder.decode(payload, context), (first) => {
			const opened = readablePayload(first);

			if (opened === undefined) return Effect.succeed(first);

			return Effect.map(kept.decode(opened.payload, context), (second) =>
				then(first, () => second),
			);
		});
	};

	const many = (
		decoder: PayloadDecoder,
		entries: ReadonlyArray<PayloadEntry>,
	): Effect.Effect<ReadonlyArray<DecodedPayload>, DataError> =>
		decoder.decodeMany === undefined
			? Effect.forEach(entries, (entry) =>
					decoder.decode(entry.payload, entry.context),
				)
			: decoder.decodeMany(entries);

	const decodeMany = (
		entries: ReadonlyArray<PayloadEntry>,
	): Effect.Effect<ReadonlyArray<DecodedPayload>, DataError> =>
		Effect.gen(function* () {
			const out: Array<DecodedPayload> = Array.from({ length: entries.length });
			const groups = { sealed: [] as number[], kept: [] as number[] };
			const mixed: number[] = [];

			entries.forEach((entry, index) => {
				if (!decoders.keeps(entry.payload)) groups.sealed.push(index);
				else if (sealedDecoder !== undefined && sealed(entry.payload)) {
					mixed.push(index);
				} else groups.kept.push(index);
			});

			if (groups.sealed.length > 0) {
				const answered =
					sealedDecoder === undefined
						? groups.sealed.map((index) => entries[index]!.payload)
						: yield* many(
								sealedDecoder,
								groups.sealed.map((index) => entries[index]!),
							);

				groups.sealed.forEach((index, at) => {
					out[index] = answered[at]!;
				});
			}

			if (groups.kept.length > 0) {
				if (kept === undefined) {
					return yield* Effect.fail(
						noValues(entries[groups.kept[0]!]!.context, decoders.keptService),
					);
				}

				const answered = yield* many(
					kept,
					groups.kept.map((index) => entries[index]!),
				);

				groups.kept.forEach((index, at) => {
					out[index] = answered[at]!;
				});
			}

			for (const index of mixed) {
				const entry = entries[index]!;

				out[index] = yield* decode(entry.payload, entry.context);
			}

			return out;
		});

	return {
		name: "reader",
		encode: (_payload, context) => Effect.fail(writes(context)),
		decode,
		decodeMany,
	};
};

/** `readerOf`, for a synchronous SQLite consumer. */
const syncReaderOf = (
	decoders: Decoders<SyncPayloadDecoder>,
): SyncPayloadTransform => {
	const { sealed: sealedDecoder, kept } = decoders;

	const decode = (
		payload: Schema.Json,
		context: PayloadContext,
	): DecodedPayload => {
		if (!decoders.keeps(payload)) {
			return sealedDecoder === undefined
				? payload
				: sealedDecoder.decode(payload, context);
		}

		if (kept === undefined) throw noValues(context, decoders.keptService);

		if (sealedDecoder === undefined || !sealed(payload)) {
			return kept.decode(payload, context);
		}

		return then(sealedDecoder.decode(payload, context), (opened) =>
			kept.decode(opened, context),
		);
	};

	return {
		name: "reader",
		encode: (_payload, context) => {
			throw writes(context);
		},
		decode,
		decodeMany: (entries) =>
			entries.map((entry) => decode(entry.payload, entry.context)),
	};
};

/**
 * A reader of the forms among `names` it knows: `encrypted`, through
 * `sealing` (`encrypted()` with the layer's keys), and `kept-apart`,
 * through `keptApart()` over the `KeptValues` — `SyncKeptValues` on the
 * synchronous face — of the fiber that reads. A kept reference read where
 * none is provided fails the read, naming what to provide; it is never
 * handed on as the value. Nothing when it knows none of `names`.
 */
export const makeReader = (
	names: ReadonlyArray<string>,
	sealing: Protection<never>,
):
	| {
			readonly protect: Protection<never>;
			readonly opens: ReadonlyArray<string>;
	  }
	| undefined => {
	const opens = names.filter((name) => readerForms.includes(name));

	if (opens.length === 0) return undefined;

	const seals = opens.includes("encrypted");
	const keeps = opens.includes("kept-apart");
	const keeping = keptApart();

	const protect: Protection<never> = {
		_tag: "Protection",
		name: opens[0],
		bind: (target: ProtectionTarget): BoundProtection<never> => {
			const sealedBound = seals
				? (sealing.bind(target) as unknown as Record<
						string,
						Effect.Effect<unknown> | undefined
					>)
				: undefined;

			const keptBound = keeps ? keeping.bind(target) : undefined;
			const keptHere = keptAt(
				planOf(target.events, target.subject ?? aggregateSubject),
			);

			const face = <A>(name: string) =>
				sealedBound?.[name] === undefined
					? Effect.succeed(undefined)
					: (sealedBound[name] as Effect.Effect<A>);

			const transform = Effect.gen(function* () {
				const sealedDecoder = yield* face<PayloadTransform>("transform");
				const values = yield* Effect.serviceOption(KeptValues);

				const kept =
					keptBound === undefined || Option.isNone(values)
						? undefined
						: yield* Effect.provideService(
								keptBound.transform,
								KeptValues,
								values.value,
							);

				return readerOf({
					sealed: sealedDecoder,
					kept,
					keptService: "KeptValues",
					keeps: keeps ? keptHere : () => false,
				});
			});

			const syncTransform = Effect.gen(function* () {
				const sealedDecoder =
					yield* face<SyncPayloadTransform>("syncTransform");

				const values = yield* Effect.serviceOption(SyncKeptValues);

				const kept =
					keptBound === undefined || Option.isNone(values)
						? undefined
						: yield* Effect.provideService(
								keptBound.syncTransform,
								SyncKeptValues,
								values.value,
							);

				return syncReaderOf({
					sealed: sealedDecoder,
					kept,
					keptService: "SyncKeptValues",
					keeps: keeps ? keptHere : () => false,
				});
			});

			return {
				transform,
				projectionTransform: transform,
				syncTransform,
			} as unknown as BoundProtection<never>;
		},
	};

	return { protect, opens };
};
