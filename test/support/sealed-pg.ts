import {
	type DataError,
	type EventPayloadContext,
	type Forgotten,
	type PayloadContext,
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

				yield* sql`
					INSERT INTO subject_keys (subject, key)
					VALUES (${context.aggregateId}, ${crypto.randomUUID()})
					ON CONFLICT DO NOTHING
				`.pipe(Effect.mapError(fault("Failed to make a key")));

				if (context.kind === "event") {
					yield* sql`
						INSERT INTO sealed_index (event_id, subject)
						VALUES (${context.eventId}::uuid, ${context.aggregateId})
					`.pipe(Effect.mapError(fault("Failed to index the event")));
				}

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
