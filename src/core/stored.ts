import { Result, Schema } from "effect";
import {
	type DataError,
	type UpcasterRegistry,
	serializationError,
} from "./types";

/**
 * Raw row as persisted. `payload` is still in its encoded (JSON) form — an
 * upcaster chain runs over it before the schema decodes it.
 */
export interface StoredEvent {
	readonly globalSeq: number;
	readonly eventId: string;
	readonly aggregateType: string;
	readonly aggregateId: string;
	readonly version: number;
	readonly eventType: string;
	readonly schemaVersion: number;
	readonly payload: Schema.Json;
	readonly metadata: Schema.Json;
	readonly occurredAt: Date;
	/**
	 * The labels of the fields that read as erased once the payload was
	 * decoded: their key is gone and they hold their erased value. Absent when
	 * none did, and on an event not yet decoded.
	 */
	readonly erased?: ReadonlyArray<string> | undefined;
}

/** One parameterised statement of a batch a store commits atomically. */
export interface BatchStatement {
	readonly sql: string;
	readonly params?: ReadonlyArray<unknown>;
}

export interface BatchStatementResult {
	readonly affectedRows: number;
}

/** The discriminant a store files an event under. */
export const eventTypeOf = (event: unknown): string => {
	const tag = (event as { readonly _tag?: unknown })._tag;

	return typeof tag === "string" ? tag : "Event";
};

/**
 * Walks the upcaster chain from the stored version up to the current one.
 * Fails loudly on a gap rather than handing a stale shape to the decoder.
 */
export function upcast(
	upcasters: UpcasterRegistry,
	eventType: string,
	fromVersion: number,
	toVersion: number,
	payload: Schema.Json,
): Result.Result<Schema.Json, DataError> {
	if (fromVersion > toVersion) {
		return Result.fail(
			serializationError(
				`Event ${eventType} was written with schema version ${fromVersion}, newer than the supported ${toVersion}`,
				undefined,
			),
		);
	}

	let current = payload;

	for (let v = fromVersion; v < toVersion; v++) {
		const step = upcasters[eventType]?.[v];

		if (!step) {
			return Result.fail(
				serializationError(
					`No upcaster registered for ${eventType} from schema version ${v} to ${v + 1}`,
					undefined,
				),
			);
		}

		current = step(current);
	}

	return Result.succeed(current);
}

export function decodeStoredEvent<Event>(
	codec: Schema.Codec<Event, Schema.Json>,
	schemaVersion: number,
	upcasters: UpcasterRegistry,
	stored: StoredEvent,
): Result.Result<Event, DataError> {
	return Result.flatMap(
		upcast(
			upcasters,
			stored.eventType,
			stored.schemaVersion,
			schemaVersion,
			stored.payload,
		),
		(payload) =>
			Result.mapError(
				Schema.decodeUnknownResult(codec)(payload),
				(issue): DataError =>
					serializationError(
						`Failed to decode ${stored.eventType} (event ${stored.eventId}): ${issue.message}`,
						issue,
					),
			),
	);
}

export function toSafeInteger(
	value: number | bigint | string,
	field: string,
): number {
	const b = typeof value === "bigint" ? value : BigInt(value);

	if (
		b > BigInt(Number.MAX_SAFE_INTEGER) ||
		b < BigInt(Number.MIN_SAFE_INTEGER)
	) {
		throw new Error(
			`Integer overflow on ${field}: ${value} exceeds safe integer range`,
		);
	}

	return Number(b);
}
