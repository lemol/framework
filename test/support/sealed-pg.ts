import {
	type DataError,
	type EventPayloadContext,
	type Forgotten,
	type PayloadContext,
	type PayloadEntry,
	type PayloadTransform,
	forgotten,
	serializationError,
	storageError,
} from "@lemol/framework/core";
import { Effect, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

/**
 * A payload transform for the Postgres suites: one key per aggregate in a
 * table of the database's own, and an index row per event, both written in
 * the append's transaction. The "cipher" is a XOR under the key: enough that
 * the stored payload holds no plaintext, and that losing the key loses it.
 */
export const sealedTablesSql = [
	`CREATE TABLE IF NOT EXISTS subject_keys (subject text PRIMARY KEY, key text NOT NULL)`,
	`CREATE TABLE IF NOT EXISTS sealed_index (event_id uuid PRIMARY KEY, subject text NOT NULL)`,
	`CREATE TABLE IF NOT EXISTS sealed_snapshots (subject text NOT NULL, version integer NOT NULL)`,
	`CREATE TABLE IF NOT EXISTS kept_apart (event_id uuid PRIMARY KEY, payload jsonb NOT NULL)`,
];

export interface SealedCalls {
	encode: number;
	decode: number;
	decodeMany: Array<number>;
	decoded: Array<PayloadContext>;
	encoded: Array<PayloadContext>;
}

const xor = (bytes: Uint8Array, key: string): Uint8Array => {
	const k = new TextEncoder().encode(key);

	return bytes.map((byte, index) => byte ^ (k[index % k.length] ?? 0));
};

export const seal = (json: Schema.Json, key: string): Schema.Json => ({
	sealed: Buffer.from(
		xor(new TextEncoder().encode(JSON.stringify(json)), key),
	).toString("base64"),
});

export const unseal = (payload: Schema.Json, key: string): Schema.Json => {
	const sealed = (payload as { readonly sealed?: unknown }).sealed;

	if (typeof sealed !== "string") {
		throw new Error("The payload is not sealed");
	}

	return JSON.parse(
		new TextDecoder().decode(xor(Buffer.from(sealed, "base64"), key)),
	) as Schema.Json;
};

export interface SealedOptions {
	/** Leave `decodeMany` out, so every event goes through `decode`. */
	readonly perEvent?: boolean | undefined;
	/** Fail `encode` for this aggregate, after its rows are written. */
	readonly failFor?: string | undefined;
	/** Runs after `decodeMany` has read its keys, before it answers. */
	readonly afterDecodeMany?:
		| ((entries: ReadonlyArray<PayloadEntry>) => Effect.Effect<void>)
		| undefined;
}

export const makeSealed = Effect.fnUntraced(function* (
	options: SealedOptions = {},
) {
	const sql = yield* SqlClient;

	const calls: SealedCalls = {
		encode: 0,
		decode: 0,
		decodeMany: [],
		decoded: [],
		encoded: [],
	};

	const fault = (message: string) => (error: unknown) =>
		storageError(message, error);

	const keyOf = (subject: string) =>
		sql<{ readonly key: string }>`
			SELECT key FROM subject_keys WHERE subject = ${subject}
		`.pipe(
			Effect.map((rows) => rows[0]?.key),
			Effect.mapError(fault(`Failed to read the key of ${subject}`)),
		);

	const open = (
		payload: Schema.Json,
		key: string | undefined,
	): Effect.Effect<Schema.Json | Forgotten, DataError> =>
		key === undefined
			? Effect.succeed(forgotten)
			: Effect.try({
					try: () => unseal(payload, key),
					catch: (error) => serializationError("Failed to unseal", error),
				});

	const transform: PayloadTransform = {
		encode: (json, context) =>
			Effect.gen(function* () {
				calls.encode += 1;
				calls.encoded.push(context);

				// A snapshot is written by a load: it never makes a key, or a
				// load that raced a forgetting would make the subject readable
				// again. Without its key, the snapshot is not written.
				if (context.kind === "snapshot") {
					const key = yield* keyOf(context.aggregateId);

					if (key === undefined) return forgotten;

					yield* sql`
						INSERT INTO sealed_snapshots (subject, version)
						VALUES (${context.aggregateId}, ${context.version})
					`.pipe(Effect.mapError(fault("Failed to record the snapshot")));

					return seal(json, key);
				}

				yield* sql`
					INSERT INTO subject_keys (subject, key)
					VALUES (${context.aggregateId}, ${crypto.randomUUID()})
					ON CONFLICT DO NOTHING
				`.pipe(Effect.mapError(fault("Failed to make a key")));

				yield* sql`
					INSERT INTO sealed_index (event_id, subject)
					VALUES (${context.eventId}::uuid, ${context.aggregateId})
				`.pipe(Effect.mapError(fault("Failed to index the event")));

				if (options.failFor === context.aggregateId) {
					return yield* Effect.fail(
						storageError(`Refused to seal ${context.aggregateId}`, undefined),
					);
				}

				const key = yield* keyOf(context.aggregateId);

				if (key === undefined) {
					return yield* Effect.fail(storageError("No key", undefined));
				}

				return seal(json, key);
			}),
		decode: (payload, context) =>
			Effect.gen(function* () {
				calls.decode += 1;
				calls.decoded.push(context);

				return yield* open(payload, yield* keyOf(context.aggregateId));
			}),
		decodeMany: options.perEvent
			? undefined
			: (entries) =>
					Effect.gen(function* () {
						calls.decodeMany.push(entries.length);

						for (const entry of entries) calls.decoded.push(entry.context);

						const subjects = [
							...new Set(entries.map((entry) => entry.context.aggregateId)),
						];

						const rows = yield* sql<{
							readonly subject: string;
							readonly key: string;
						}>`
							SELECT subject, key FROM subject_keys
							WHERE subject IN (SELECT jsonb_array_elements_text(${JSON.stringify(subjects)}::text::jsonb))
						`.pipe(Effect.mapError(fault("Failed to read the keys")));

						const keys = new Map(rows.map((row) => [row.subject, row.key]));

						if (options.afterDecodeMany) {
							yield* options.afterDecodeMany(entries);
						}

						return yield* Effect.forEach(entries, (entry) =>
							open(entry.payload, keys.get(entry.context.aggregateId)),
						);
					}),
	};

	return { transform, calls };
});

/** Forgets a subject: its key is gone, and no event is rewritten. */
export const forget = Effect.fnUntraced(function* (subject: string) {
	const sql = yield* SqlClient;

	yield* sql`DELETE FROM subject_keys WHERE subject = ${subject}`;
});

export const isEventContext = (
	context: PayloadContext,
): context is EventPayloadContext => context.kind === "event";

/**
 * A transform that keeps each event's payload apart, in a table of its own
 * keyed by the event's id, and leaves JSON `null` in the log.
 */
export const makeKeptApart = Effect.fnUntraced(function* () {
	const sql = yield* SqlClient;

	const fault = (message: string) => (error: unknown) =>
		storageError(message, error);

	const read = (eventId: string) =>
		sql<{ readonly payload: string }>`
			SELECT payload::text AS payload FROM kept_apart WHERE event_id = ${eventId}::uuid
		`.pipe(
			Effect.map((rows): Schema.Json | Forgotten => {
				const row = rows[0];

				return row === undefined
					? forgotten
					: (JSON.parse(row.payload) as Schema.Json);
			}),
			Effect.mapError(fault(`Failed to read ${eventId}`)),
		);

	const transform: PayloadTransform = {
		encode: (json, context) =>
			context.kind === "snapshot"
				? Effect.succeed(json)
				: sql`
						INSERT INTO kept_apart (event_id, payload)
						VALUES (${context.eventId}::uuid, ${JSON.stringify(json)}::text::jsonb)
					`.pipe(
						Effect.as(null),
						Effect.mapError(fault("Failed to keep the payload apart")),
					),
		decode: (payload, context) =>
			context.kind === "snapshot"
				? Effect.succeed(payload)
				: read(context.eventId),
	};

	return transform;
});
