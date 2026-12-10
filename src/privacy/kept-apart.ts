import {
	type DataError,
	type DecodedPayload,
	type PayloadContext,
	type PayloadTransform,
	type Protection,
	type ProtectionTarget,
	aggregateSubject,
	erasedPayload,
	serializationError,
} from "@lemol/framework/core";
import { Context, Effect, Schema } from "effect";
import { type AccessLog, type OpenedData, currentAccessLog } from "./access";
import {
	type Location,
	type Plan,
	builtAccessLog,
	describe,
	fieldsFor,
	locate,
	planOf,
	prefixedStrings,
	setAt,
	subjectOf,
} from "./plan";
import { fromBase64Url, textSegment } from "./protected-value";

/**
 * Declared fields kept out of the log: each value in a row of a values table
 * beside the events, and a reference to it in the stored payload. Erasing a
 * subject deletes its rows; correcting a value updates them.
 *
 * @module privacy/kept-apart
 */

/**
 * Every reference starts with this. A string that starts with it is read as
 * one, wherever it is, and one written in by a caller is refused.
 */
export const keptValuePrefix = "pv1.KEPT.";

/** One declared value of a subject, as its row holds it. */
export interface KeptField {
	/** The value as the field's codec writes it. */
	readonly value: Schema.Json;
	readonly category: string;
	/** The declared path, as `personalFields` names it. */
	readonly path: string;
	readonly label: string;
}

/**
 * One row of the values table: a subject's declared values in one event,
 * or in one aggregate's snapshot, keyed by their place in the payload.
 */
export interface KeptRow {
	/** The event's id, or `snapshotOwner(...)` for a snapshot. */
	readonly owner: string;
	readonly subject: string;
	readonly aggregateType: string;
	readonly aggregateId: string;
	readonly fields: Readonly<Record<string, KeptField>>;
}

/**
 * The values table, on one store. Every call runs in the transaction in
 * context, so the rows of an append commit with its events or not at all.
 */
export interface KeptValues {
	/** Adds an event's rows. */
	readonly insert: (
		rows: ReadonlyArray<KeptRow>,
	) => Effect.Effect<void, DataError>;
	/** Puts these rows in place of every row the owner has: a snapshot's. */
	readonly replace: (
		owner: string,
		rows: ReadonlyArray<KeptRow>,
	) => Effect.Effect<void, DataError>;
	/** Every row of these owners, with one query. */
	readonly read: (
		owners: ReadonlyArray<string>,
	) => Effect.Effect<ReadonlyArray<KeptRow>, DataError>;
}

export const KeptValues = Context.Service<KeptValues>(
	"@lemol/framework/privacy/KeptValues",
);

/** The owner a snapshot's rows are kept under: one snapshot per aggregate. */
export const snapshotOwner = (
	aggregateType: string,
	aggregateId: string,
): string => `snapshot:${aggregateType}:${aggregateId}`;

const ownerOf = (context: PayloadContext): string =>
	context.kind === "event"
		? context.eventId
		: snapshotOwner(context.aggregateType, context.aggregateId);

/** Where a value sits in the payload, as the row's `fields` keys it. */
export const slotOf = (at: Location): string => JSON.stringify(at);

const decoder = new TextDecoder("utf-8", { fatal: true });

const SEGMENT = /^[A-Za-z0-9_-]*$/;

/**
 * A reference: `pv1.KEPT.<label>.<erased>`, both in base64url. It carries
 * what the value reads as once its row is gone, and never the value.
 */
export const formatKeptReference = (
	label: string,
	erased: Schema.Json,
): string =>
	`${keptValuePrefix}${textSegment(label)}.${textSegment(JSON.stringify(erased))}`;

/** A reference's label and erased value, or a reason it is not one. */
export const parseKeptReference = (
	text: string,
): { readonly label: string; readonly erased: Schema.Json } | string => {
	const segments = text.slice(keptValuePrefix.length).split(".");

	if (!text.startsWith(keptValuePrefix) || segments.length !== 2) {
		return "it does not have a label and an erased value";
	}

	const [label, erased] = segments as [string, string];

	if (!SEGMENT.test(label) || !SEGMENT.test(erased)) {
		return "a segment is not base64url";
	}

	try {
		return {
			label: decoder.decode(fromBase64Url(label)),
			erased: JSON.parse(decoder.decode(fromBase64Url(erased))) as Schema.Json,
		};
	} catch {
		return "its label or erased value does not decode";
	}
};

/** Whether a protection keeps values apart rather than sealing them. */
export const isKeptApartProtection = (protect: unknown): boolean =>
	typeof protect === "object" &&
	protect !== null &&
	(protect as { readonly keptApart?: unknown }).keptApart === true;

/** Whether a JSON value contains a string starting with the kept-value prefix. */
export const hasKeptReference = (value: Schema.Json): boolean =>
	prefixedStrings(value, keptValuePrefix).length > 0;

/**
 * Each declared field kept out of the log, in a row of the values table
 * beside the events, and read as its erased value once that row is gone: a
 * repository's `protect`, beside `encrypted()`, over the same declarations.
 *
 * Writing, after the codec, takes each declared field's JSON out of the
 * payload and puts a reference in its place, one that carries the field's
 * label and erased value; the values go to one row per event and subject,
 * through `KeptValues`, in the append's transaction. A snapshot's values go
 * to the rows of its aggregate, which each snapshot replaces. A string that
 * reads as a reference and was not written here is refused, so a value
 * someone typed cannot read as another.
 *
 * Reading, before the upcasters, resolves every reference wherever it is,
 * with no schema, and a whole load or page with one `read`: a reference
 * resolves only at the place it was written, in the event it was written
 * in. One whose row or place is gone reads as its erased value, and its
 * label is reported, as under encryption.
 *
 * What stays in the log: the aggregate's id, the event's type, its
 * metadata, its tags, every undeclared field, and each declared field's
 * label and erased value.
 */
export const keptApart = (): Protection<KeptValues> =>
	({
		_tag: "Protection",
		keptApart: true as const,
		bind: (target: ProtectionTarget) => {
			const events = planOf(target.events, target.subject ?? aggregateSubject);
			const snapshots =
				target.snapshots === undefined
					? undefined
					: planOf(target.snapshots, aggregateSubject);

			const transform = Effect.gen(function* () {
				const values = yield* Effect.service(KeptValues);

				return makeTransform(values, events, snapshots, yield* builtAccessLog);
			});

			return { transform, projectionTransform: transform };
		},
	}) as Protection<KeptValues>;

const makeTransform = (
	values: KeptValues,
	events: Plan,
	snapshots: Plan | undefined,
	built: AccessLog | undefined,
): PayloadTransform => {
	const encode: PayloadTransform["encode"] = (payload, context) =>
		Effect.gen(function* () {
			if (prefixedStrings(payload, keptValuePrefix).length > 0) {
				return yield* Effect.fail(
					serializationError(
						`${describe(context)} holds a string that reads as a kept value's reference, and was not written here`,
						undefined,
					),
				);
			}

			const plan = context.kind === "event" ? events : snapshots;
			const owner = ownerOf(context);

			const located =
				plan === undefined
					? []
					: fieldsFor(plan, payload).flatMap((field) =>
							locate(payload, field.steps).map((each) => ({
								field,
								...each,
							})),
						);

			const bySubject = new Map<string, Record<string, KeptField>>();
			let out = located.length === 0 ? payload : structuredClone(payload);

			for (const { field, at, value } of located) {
				const subject = subjectOf(field, payload, context);

				if (subject === undefined) {
					return yield* Effect.fail(
						serializationError(
							`Protected field ${field.label} of ${describe(context)} names a subject field that holds no id`,
							undefined,
						),
					);
				}

				const fields = bySubject.get(subject) ?? {};

				fields[slotOf(at)] = {
					value,
					category: field.category,
					path: field.path,
					label: field.label,
				};
				bySubject.set(subject, fields);
				out = setAt(out, at, formatKeptReference(field.label, field.erased));
			}

			const rows = [...bySubject].map(([subject, fields]): KeptRow => ({
				owner,
				subject,
				aggregateType: context.aggregateType,
				aggregateId: context.aggregateId,
				fields,
			}));

			if (context.kind === "snapshot") {
				yield* values.replace(owner, rows);
			} else if (rows.length > 0) {
				yield* values.insert(rows);
			}

			return out;
		});

	const decodeMany = (
		entries: ReadonlyArray<{
			readonly payload: Schema.Json;
			readonly context: PayloadContext;
		}>,
	): Effect.Effect<ReadonlyArray<DecodedPayload>, DataError> =>
		Effect.gen(function* () {
			const parsed: Array<
				ReadonlyArray<{
					readonly at: Location;
					readonly label: string;
					readonly erased: Schema.Json;
				}>
			> = [];

			for (const entry of entries) {
				const references: Array<{
					readonly at: Location;
					readonly label: string;
					readonly erased: Schema.Json;
				}> = [];

				for (const { at, text } of prefixedStrings(
					entry.payload,
					keptValuePrefix,
				)) {
					const reference = parseKeptReference(text);

					if (typeof reference === "string") {
						return yield* Effect.fail(
							serializationError(
								`A kept value's reference in ${describe(entry.context)} is malformed: ${reference}`,
								undefined,
							),
						);
					}

					references.push({ at, ...reference });
				}

				parsed.push(references);
			}

			const owners = [
				...new Set(
					entries.flatMap((entry, index) =>
						parsed[index]!.length === 0 ? [] : [ownerOf(entry.context)],
					),
				),
			];

			const rows = owners.length === 0 ? [] : yield* values.read(owners);

			// Each owner's places, whoever's they are: a place is one subject's.
			const slots = new Map<
				string,
				Map<string, { readonly subject: string; readonly field: KeptField }>
			>();

			for (const row of rows) {
				const byPlace = slots.get(row.owner) ?? new Map();

				for (const [slot, field] of Object.entries(row.fields)) {
					byPlace.set(slot, { subject: row.subject, field });
				}

				slots.set(row.owner, byPlace);
			}

			const reads: Array<OpenedData> = [];
			const decoded: Array<DecodedPayload> = [];

			for (const [index, entry] of entries.entries()) {
				const references = parsed[index]!;

				if (references.length === 0) {
					decoded.push(entry.payload);

					continue;
				}

				const byPlace = slots.get(ownerOf(entry.context));
				let out = structuredClone(entry.payload);
				const erased: Array<string> = [];

				for (const { at, label, erased: erasedValue } of references) {
					const found = byPlace?.get(slotOf(at));

					if (found === undefined) {
						out = setAt(out, at, erasedValue);
						erased.push(label);

						continue;
					}

					reads.push({
						subject: found.subject,
						what: {
							aggregate: [
								entry.context.aggregateType,
								entry.context.aggregateId,
							],
						},
					});
					out = setAt(out, at, found.field.value);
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
