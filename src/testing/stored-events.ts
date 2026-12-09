import {
	type EventMetadata,
	type EventSource,
	type StoredEvent,
	type Tagged,
	emptyMetadata,
	eventTypeOf,
} from "@lemol/framework/core";
import { Result, Schema } from "effect";

export interface StoredEventsOptions {
	/**
	 * A log these events follow: sequence numbers go on from its last, and
	 * versions from this aggregate's last in it.
	 */
	readonly after?: ReadonlyArray<StoredEvent> | undefined;
	/** Every event's metadata; `emptyMetadata` when left out. */
	readonly metadata?: EventMetadata | undefined;
	/** Every event's time; now when left out. */
	readonly occurredAt?: Date | undefined;
}

/**
 * The rows a log would hand a projection for these events of one aggregate:
 * encoded with the source's codec, at its schema version, with ids, versions
 * and sequence numbers filled in. Feed them to `applyProjection`; the database
 * its handlers write to is the caller's to set up.
 *
 * Throws when the source cannot encode an event, as a store would refuse it.
 * The source's payload transform is not applied: give `applyProjection` the
 * source without it, or the rows would be decoded as if transformed.
 */
export function storedEvents<Event extends Tagged>(
	source: EventSource<Event>,
	aggregateId: string,
	events: ReadonlyArray<Event>,
	options: StoredEventsOptions = {},
): ReadonlyArray<StoredEvent> {
	const after = options.after ?? [];
	const metadata: Schema.Json = { ...(options.metadata ?? emptyMetadata) };
	const occurredAt = options.occurredAt ?? new Date();
	const encode = Schema.encodeResult(source.events);

	// A loop, not `Math.max(...after)`: spreading a long log into arguments
	// overflows the stack.
	let lastSeq = 0;
	let lastVersion = 0;

	for (const stored of after) {
		lastSeq = Math.max(lastSeq, stored.globalSeq);

		if (
			stored.aggregateType === source.aggregateType &&
			stored.aggregateId === aggregateId
		) {
			lastVersion = Math.max(lastVersion, stored.version);
		}
	}

	return events.map((event, i) => {
		const eventType = eventTypeOf(event);
		const payload = encode(event);

		if (Result.isFailure(payload)) {
			throw new Error(
				`storedEvents: cannot encode ${eventType} for ${source.aggregateType} ${aggregateId}: ${payload.failure.message}`,
				{ cause: payload.failure },
			);
		}

		return {
			globalSeq: lastSeq + i + 1,
			eventId: crypto.randomUUID(),
			aggregateType: source.aggregateType,
			aggregateId,
			version: lastVersion + i + 1,
			eventType,
			schemaVersion: source.schemaVersion,
			payload: payload.success,
			metadata,
			occurredAt,
		};
	});
}
