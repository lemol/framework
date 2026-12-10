import {
	type EventMetadata,
	type StoredEvent,
	type TaggedEventStore,
	type TaggedSequencedEvent,
	appendConditionFailed,
	emptyMetadata,
	eventTypeOf,
	matchesQuery,
	tagValue,
	untaggedConditionItem,
} from "@lemol/framework/core";
import { Effect, type Schema } from "effect";

export interface MemoryTaggedStoreOptions {
	readonly aggregateType?: string | undefined;
	readonly schemaVersion?: number | undefined;
}

/**
 * The specification in a few lines, with positions counting from 1: what the
 * conformance suite is checked against before a real store runs it.
 */
export const makeMemoryTaggedStore = <Event>(
	options: MemoryTaggedStoreOptions = {},
): TaggedEventStore<Event, number> => {
	const aggregateType = options.aggregateType ?? "Memory";
	const schemaVersion = options.schemaVersion ?? 1;
	const log: Array<TaggedSequencedEvent<Event, number>> = [];

	const matching = (query: Parameters<typeof matchesQuery>[0], after: number) =>
		log.filter(
			({ event, tags, position }) =>
				position > after &&
				matchesQuery(query, { eventType: eventTypeOf(event), tags }),
		);

	return {
		aggregateType,
		query: (query, after = 0) =>
			Effect.sync(() => ({
				events: matching(query, after),
				position: Math.max(after, log.length),
			})),
		appendIf: (events, condition, metadata: EventMetadata = emptyMetadata) =>
			Effect.suspend(() => {
				if (condition) {
					const untagged = untaggedConditionItem(condition.failIfEventsMatch);

					if (untagged) return Effect.die(new Error(untagged));
				}

				if (events.length === 0) return Effect.succeed([]);

				if (
					condition &&
					matching(condition.failIfEventsMatch, condition.after ?? 0).length > 0
				) {
					return Effect.fail(
						appendConditionFailed(condition.failIfEventsMatch, undefined),
					);
				}

				const storedMetadata = JSON.parse(
					JSON.stringify(metadata),
				) as Schema.Json;

				const appended = events.map(({ event, tags }, index) => {
					const position = log.length + index + 1;
					const eventId = crypto.randomUUID();

					const stored: StoredEvent = {
						globalSeq: position,
						eventId,
						aggregateType,
						aggregateId: eventId,
						version: 1,
						eventType: eventTypeOf(event),
						schemaVersion,
						payload: event as unknown as Schema.Json,
						metadata: storedMetadata,
						occurredAt: new Date(),
					};

					return {
						event,
						stored,
						tags: [...new Set(tags.map(tagValue))].toSorted(),
						position,
					};
				});

				log.push(...appended);

				return Effect.succeed(appended);
			}),
	};
};
