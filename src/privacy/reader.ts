/**
 * What a consumer under a preset reads a source through when the source
 * states no protection of its own: every form the preset accepts for it,
 * told apart by what each stored value says it is. A consumer cannot know
 * which form the source's repository chose — it may be built before that
 * repository, or on a node where none is built — so it opens each one.
 *
 * A kept reference is told from a string that only looks like one by
 * where it is: in a field the source declares, in the shape the event was
 * written in. A protection reads before the upcasters, so an event
 * written before a declared field moved holds its reference where the
 * field was then; the reader brings a copy of the payload up to the
 * current shape to find it.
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
	type UpcasterRegistry,
	aggregateSubject,
	erasedPayload,
	readablePayload,
	serializationError,
	storageError,
	upcast,
} from "@lemol/framework/core";
import { Effect, Option, Result, type Schema } from "effect";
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

const keptIn = (plan: Plan, payload: Schema.Json): boolean =>
	fieldsFor(plan, payload).some((field) =>
		locate(payload, field.steps).some(
			({ value }) =>
				typeof value === "string" && value.startsWith(keptValuePrefix),
		),
	);

/**
 * Whether a declared field of the payload holds a kept reference: only then
 * is it read as kept apart. Declared in the shape the event was written
 * in: a payload of an older version is brought, as a copy, to the current
 * one by the source's upcasters, and its declared fields looked at there.
 * A string that only looks like a reference, typed into a field nothing
 * declares, is read as a source that seals its values reads it, and cannot
 * stop a consumer.
 */
const keptAt =
	(
		plan: Plan,
		history: {
			readonly schemaVersion: number | undefined;
			readonly upcasters: UpcasterRegistry | undefined;
		},
	) =>
	(payload: Schema.Json, context: PayloadContext): boolean => {
		if (prefixedStrings(payload, keptValuePrefix).length === 0) return false;

		if (keptIn(plan, payload)) return true;

		const current = history.schemaVersion;

		if (
			context.kind !== "event" ||
			current === undefined ||
			context.schemaVersion >= current
		) {
			return false;
		}

		try {
			const upcasted = upcast(
				history.upcasters ?? {},
				context.eventType,
				context.schemaVersion,
				current,
				structuredClone(payload),
			);

			// An event the upcasters cannot bring up fails where it is decoded.
			return Result.isSuccess(upcasted) && keptIn(plan, upcasted.success);
		} catch {
			return false;
		}
	};

const missing = (
	context: PayloadContext,
	form: string,
	service: string,
): DataError =>
	storageError(
		`${describe(context)} holds a ${form} value, and the consumer reading it has no ${service}: provide it where the consumer runs`,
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
	/** Why a sealed value cannot be opened here, where encrypted is not bound for want of it. */
	readonly sealedMissing: string | undefined;
	readonly kept: F | undefined;
	readonly keptService: string;
	readonly keeps: (payload: Schema.Json, context: PayloadContext) => boolean;
}

/**
 * Which decoder a payload goes to: `sealed` — the encrypted one, which a
 * payload with neither form goes through too where there is one, as a
 * source that takes it reads it — `kept`, or `both`, in turn; or the
 * failure that names what the consumer lacks to read it.
 */
type Route = "sealed" | "kept" | "both" | DataError;

const routeOf = <F>(
	decoders: Decoders<F>,
	payload: Schema.Json,
	context: PayloadContext,
): Route => {
	const isSealed = sealed(payload);

	if (isSealed && decoders.sealedMissing !== undefined) {
		return missing(context, "sealed", decoders.sealedMissing);
	}

	if (!decoders.keeps(payload, context)) return "sealed";

	if (decoders.kept === undefined) {
		return missing(context, "kept-apart", decoders.keptService);
	}

	return decoders.sealed === undefined || !isSealed ? "kept" : "both";
};

/** The entries of a page by route, by their index, in their order. */
const routed = <F>(
	decoders: Decoders<F>,
	entries: ReadonlyArray<PayloadEntry>,
):
	| {
			readonly sealed: ReadonlyArray<number>;
			readonly kept: ReadonlyArray<number>;
			readonly both: ReadonlyArray<number>;
	  }
	| DataError => {
	const groups = {
		sealed: [] as Array<number>,
		kept: [] as Array<number>,
		both: [] as Array<number>,
	};

	for (const [index, entry] of entries.entries()) {
		const route = routeOf(decoders, entry.payload, entry.context);

		if (typeof route !== "string") return route;

		groups[route].push(index);
	}

	return groups;
};

/**
 * Hands each payload to the decoder of the form it holds: kept references
 * to the kept-apart one, sealed values to the encrypted one, both to each in
 * turn. A page goes to each decoder in one call.
 */
const readerOf = (decoders: Decoders<PayloadDecoder>): PayloadTransform => {
	const { sealed: sealedDecoder, kept } = decoders;

	const decode = (
		payload: Schema.Json,
		context: PayloadContext,
	): Effect.Effect<DecodedPayload, DataError> => {
		const route = routeOf(decoders, payload, context);

		if (typeof route !== "string") return Effect.fail(route);

		if (route === "sealed") {
			return sealedDecoder === undefined
				? Effect.succeed(payload)
				: sealedDecoder.decode(payload, context);
		}

		if (route === "kept") return kept!.decode(payload, context);

		return Effect.flatMap(sealedDecoder!.decode(payload, context), (first) => {
			const opened = readablePayload(first);

			if (opened === undefined) return Effect.succeed(first);

			return Effect.map(kept!.decode(opened.payload, context), (second) =>
				then(first, () => second),
			);
		});
	};

	const many = (
		decoder: PayloadDecoder | undefined,
		entries: ReadonlyArray<PayloadEntry>,
	): Effect.Effect<ReadonlyArray<DecodedPayload>, DataError> => {
		if (decoder === undefined) {
			return Effect.succeed(entries.map((entry) => entry.payload));
		}

		return decoder.decodeMany === undefined
			? Effect.forEach(entries, (entry) =>
					decoder.decode(entry.payload, entry.context),
				)
			: decoder.decodeMany(entries);
	};

	const decodeMany = (
		entries: ReadonlyArray<PayloadEntry>,
	): Effect.Effect<ReadonlyArray<DecodedPayload>, DataError> =>
		Effect.gen(function* () {
			const groups = routed(decoders, entries);

			if (!("sealed" in groups)) return yield* Effect.fail(groups);

			const out: Array<DecodedPayload> = Array.from({ length: entries.length });

			const fill = (
				indices: ReadonlyArray<number>,
				answered: ReadonlyArray<DecodedPayload>,
			) => {
				indices.forEach((index, at) => {
					out[index] = answered[at]!;
				});
			};

			const pick = (indices: ReadonlyArray<number>) =>
				indices.map((index) => entries[index]!);

			if (groups.sealed.length > 0) {
				fill(groups.sealed, yield* many(sealedDecoder, pick(groups.sealed)));
			}

			if (groups.kept.length > 0) {
				fill(groups.kept, yield* many(kept, pick(groups.kept)));
			}

			for (const index of groups.both) {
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

/**
 * `readerOf`, for a synchronous SQLite consumer: a page goes to each
 * decoder in one call, so a page of kept references is one lookup of the
 * values table, as it is through `keptApart()` itself.
 */
const syncReaderOf = (
	decoders: Decoders<SyncPayloadDecoder>,
): SyncPayloadTransform => {
	const { sealed: sealedDecoder, kept } = decoders;

	const decode = (
		payload: Schema.Json,
		context: PayloadContext,
	): DecodedPayload => {
		const route = routeOf(decoders, payload, context);

		if (typeof route !== "string") throw route;

		if (route === "sealed") {
			return sealedDecoder === undefined
				? payload
				: sealedDecoder.decode(payload, context);
		}

		if (route === "kept") return kept!.decode(payload, context);

		return then(sealedDecoder!.decode(payload, context), (opened) =>
			kept!.decode(opened, context),
		);
	};

	const many = (
		decoder: SyncPayloadDecoder | undefined,
		entries: ReadonlyArray<PayloadEntry>,
	): ReadonlyArray<DecodedPayload> => {
		if (decoder === undefined) return entries.map((entry) => entry.payload);

		return decoder.decodeMany === undefined
			? entries.map((entry) => decoder.decode(entry.payload, entry.context))
			: decoder.decodeMany(entries);
	};

	const decodeMany = (
		entries: ReadonlyArray<PayloadEntry>,
	): ReadonlyArray<DecodedPayload> => {
		const groups = routed(decoders, entries);

		if (!("sealed" in groups)) throw groups;

		const out: Array<DecodedPayload> = Array.from({ length: entries.length });

		const fill = (
			indices: ReadonlyArray<number>,
			answered: ReadonlyArray<DecodedPayload>,
		) => {
			indices.forEach((index, at) => {
				out[index] = answered[at]!;
			});
		};

		const pick = (indices: ReadonlyArray<number>) =>
			indices.map((index) => entries[index]!);

		if (groups.sealed.length > 0) {
			fill(groups.sealed, many(sealedDecoder, pick(groups.sealed)));
		}

		if (groups.kept.length > 0) {
			fill(groups.kept, many(kept, pick(groups.kept)));
		}

		for (const index of groups.both) {
			const entry = entries[index]!;

			out[index] = decode(entry.payload, entry.context);
		}

		return out;
	};

	return {
		name: "reader",
		encode: (_payload, context) => {
			throw writes(context);
		},
		decode,
		decodeMany,
	};
};

/**
 * A reader of the forms among `names` it knows: `encrypted`, through
 * `sealing` (`encrypted()` with the layer's keys), and `kept-apart`,
 * through `keptApart()` over the `KeptValues` — `SyncKeptValues` on the
 * synchronous face — of the fiber that reads. A kept reference read where
 * none is provided fails the read, naming what to provide; it is never
 * handed on as the value. A form in `unavailable` is not bound: a value
 * stored in it fails the read alike, naming what the layer lacks. Nothing
 * when it knows none of `names`.
 */
export const makeReader = (
	names: ReadonlyArray<string>,
	sealing: Protection<never>,
	unavailable: ReadonlyMap<string, string> = new Map(),
):
	| {
			readonly protect: Protection<never>;
			readonly opens: ReadonlyArray<string>;
	  }
	| undefined => {
	const opens = names.filter((name) => readerForms.includes(name));

	if (opens.length === 0) return undefined;

	const seals = opens.includes("encrypted");
	const sealedMissing = seals ? unavailable.get("encrypted") : undefined;
	const keeps = opens.includes("kept-apart");
	const keeping = keptApart();

	const protect: Protection<never> = {
		_tag: "Protection",
		name: opens[0],
		bind: (target: ProtectionTarget): BoundProtection<never> => {
			const sealedBound =
				seals && sealedMissing === undefined
					? (sealing.bind(target) as unknown as Record<
							string,
							Effect.Effect<unknown> | undefined
						>)
					: undefined;

			const keptBound = keeps ? keeping.bind(target) : undefined;
			const keptHere = keeps
				? keptAt(planOf(target.events, target.subject ?? aggregateSubject), {
						schemaVersion: target.schemaVersion,
						upcasters: target.upcasters,
					})
				: () => false;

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
					sealedMissing,
					kept,
					keptService: "KeptValues",
					keeps: keptHere,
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
					sealedMissing,
					kept,
					keptService: "SyncKeptValues",
					keeps: keptHere,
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
