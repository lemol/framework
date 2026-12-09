import {
	type SequencedEvent,
	type TaggedEventStore,
	appendConditionFailed,
	eventTypeOf,
	matchesQuery,
	untaggedConditionItem,
} from "@lemol/framework/core";
import { Effect } from "effect";

/**
 * The specification in a few lines, with positions counting from 1: what the
 * conformance suite is checked against before a real store runs it.
 */
export const makeMemoryTaggedStore = <Event>(): TaggedEventStore<
	Event,
	number
> => {
	const log: Array<SequencedEvent<Event, number>> = [];

	const matching = (query: Parameters<typeof matchesQuery>[0], after: number) =>
		log.filter(
			({ event, tags, position }) =>
				position > after &&
				matchesQuery(query, { eventType: eventTypeOf(event), tags }),
		);

	return {
		query: (query, after = 0) =>
			Effect.sync(() => ({
				events: matching(query, after),
				position: Math.max(after, log.length),
			})),
		appendIf: (events, condition) =>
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

				const appended = events.map(({ event, tags }, index) => ({
					event,
					tags: [...new Set(tags)].toSorted(),
					position: log.length + index + 1,
				}));

				log.push(...appended);

				return Effect.succeed(appended);
			}),
	};
};
