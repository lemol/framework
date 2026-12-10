import { Effect } from "effect";
import type { StoredEvent } from "./stored";
import { type DataError, type EventMetadata, emptyMetadata } from "./types";

/**
 * Part of a query, as the Dynamic Consistency Boundary specification
 * (https://dcb.events/specification/) defines it: an event matches when its
 * type is any of `types` and it carries every one of `tags`. Either left out,
 * or empty, places no constraint.
 */
export interface QueryItem {
	readonly types?: ReadonlyArray<string> | undefined;
	readonly tags?: ReadonlyArray<string> | undefined;
}

/** Matches an event that any of its items matches; no items match nothing. */
export interface EventQuery {
	readonly items: ReadonlyArray<QueryItem>;
}

/** Every event. A read may take it; a condition may not: see `AppendCondition`. */
export const queryAll: EventQuery = { items: [{}] };

export const matchesQuery = (
	query: EventQuery,
	event: { readonly eventType: string; readonly tags: ReadonlyArray<string> },
): boolean =>
	query.items.some(
		(item) =>
			(item.types === undefined ||
				item.types.length === 0 ||
				item.types.includes(event.eventType)) &&
			(item.tags ?? []).every((tag) => event.tags.includes(tag)),
	);

/**
 * Refuses the append if an event matching `failIfEventsMatch` lies after
 * `after`, or anywhere in the log when `after` is left out.
 *
 * Every item of the query must name at least one tag. A store serializes
 * appends on its tags; an item with none would have nothing to lock, and two
 * appends deciding on it at once could both succeed. A rule over a type alone
 * tags its events with a constant instead, such as `invoices`.
 */
export interface AppendCondition<Position> {
	readonly failIfEventsMatch: EventQuery;
	readonly after?: Position | undefined;
}

/**
 * Why a condition cannot be used, naming the item at fault, or `undefined`
 * when it can.
 */
export const untaggedConditionItem = (
	query: EventQuery,
): string | undefined => {
	if (query.items.length === 0) {
		return "An append condition with no item matches nothing; leave the condition out instead";
	}

	const index = query.items.findIndex((item) => (item.tags ?? []).length === 0);

	if (index === -1) return undefined;

	return `Every item of an append condition must name a tag, and item ${index + 1} names none: tag the events it is about with a constant if no value fits`;
};

/** Every tag a condition names, once each and sorted: the order to lock them in. */
export const conditionTags = (query: EventQuery): ReadonlyArray<string> =>
	[...new Set(query.items.flatMap((item) => item.tags ?? []))].toSorted();

/**
 * A condition that needs more bound parameters in one statement than the
 * store's database takes — D1 takes 100 — refused before anything is
 * written, never truncated. One item cannot be split, so a single item past
 * the limit is always refused; what a store chunks, it says beside its own
 * maker.
 */
export interface ConditionTooLarge {
	readonly _tag: "ConditionTooLarge";
	readonly message: string;
	readonly query: EventQuery;
	readonly paramCount: number;
	readonly maxParams: number;
}

export const conditionTooLarge = (
	query: EventQuery,
	paramCount: number,
	maxParams: number,
): ConditionTooLarge => ({
	_tag: "ConditionTooLarge",
	message: `The append condition needs ${paramCount} bound parameters in one statement, more than the store's limit of ${maxParams}: narrow the condition instead`,
	query,
	paramCount,
	maxParams,
});

export const isConditionTooLarge = (
	error: unknown,
): error is ConditionTooLarge =>
	(error as { readonly _tag?: unknown } | null)?._tag === "ConditionTooLarge";

/**
 * A tag that is a subject's: a pseudonym of their address, say. It finds the
 * event like any tag; when the subject is forgotten, the erasure deletes it
 * from the tags table, in the forgetting transaction, so the value is free
 * again and gone from the index. The event itself stays in the log, with its
 * other tags.
 */
export interface PersonalTag {
	readonly _tag: "PersonalTag";
	readonly tag: string;
	readonly subject: string;
}

/** A tag of an event to append: a plain one, or one that is a subject's. */
export type EventTag = string | PersonalTag;

/** Marks `tag` of an event as `subject`'s, to go when they are forgotten. */
export const personalTag = (tag: string, subject: string): PersonalTag => ({
	_tag: "PersonalTag",
	tag,
	subject,
});

/** The string a query finds an event tag by. */
export const tagValue = (tag: EventTag): string =>
	typeof tag === "string" ? tag : tag.tag;

/**
 * The personal tags among an event's, once each by tag and subject, sorted. A
 * tag given both plain and personal is personal.
 */
export const personalTagsOf = (
	tags: ReadonlyArray<EventTag>,
): ReadonlyArray<Omit<PersonalTag, "_tag">> => {
	const unique = new Map<string, Omit<PersonalTag, "_tag">>();

	for (const tag of tags) {
		if (typeof tag === "string") continue;

		unique.set(JSON.stringify([tag.tag, tag.subject]), {
			tag: tag.tag,
			subject: tag.subject,
		});
	}

	// Code-unit order, as `toSorted()` puts plain tags in.
	return [...unique.entries()]
		.toSorted(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
		.map(([, tag]) => tag);
};

/** An event to append, with the tags a query will find it by. */
export interface TaggedEvent<Event> {
	readonly event: Event;
	readonly tags: ReadonlyArray<EventTag>;
}

/** An event as it lies in the log: its tags sorted, each once. */
export interface SequencedEvent<Event, Position> {
	readonly event: Event;
	readonly stored?: StoredEvent | undefined;
	readonly tags: ReadonlyArray<string>;
	readonly position: Position;
}

/** What an append hands back for each event: where it lies, and its stored row. */
export type TaggedSequencedEvent<Event, Position> = SequencedEvent<
	Event,
	Position
> & {
	readonly stored: StoredEvent;
};

export interface QueryResult<Event, Position> {
	readonly events: ReadonlyArray<SequencedEvent<Event, Position>>;
	/**
	 * Past everything the read could see. As the `after` of a condition, it
	 * refuses the append if an event the read did not see matches.
	 */
	readonly position: Position;
}

/**
 * An event matching the condition was appended after the position, or two
 * appends whose conditions overlap ran at once and this one lost. Either way
 * the decision was made on a state that is gone: read again and decide again.
 */
export interface AppendConditionFailed {
	readonly _tag: "AppendConditionFailed";
	readonly message: string;
	readonly query: EventQuery;
	readonly cause: unknown;
}

export const appendConditionFailed = (
	query: EventQuery,
	cause: unknown,
): AppendConditionFailed => ({
	_tag: "AppendConditionFailed",
	message:
		"An event matching the append condition was appended after the decision's read",
	query,
	cause,
});

export const isAppendConditionFailed = (
	error: unknown,
): error is AppendConditionFailed =>
	(error as { readonly _tag?: unknown } | null)?._tag ===
	"AppendConditionFailed";

/**
 * A log of tagged events, read by query, with an append that holds only if
 * nothing the decision depended on has changed.
 */
export interface TaggedEventStore<Event, Position> {
	/** Identity of the database service captured by a transactional store. */
	readonly transactionBinding?: unknown;
	/** What the events are filed under in the log; the bus counts by it. */
	readonly aggregateType?: string | undefined;
	/** The events after `after` that the query matches, in log order. */
	readonly query: (
		query: EventQuery,
		after?: Position,
	) => Effect.Effect<QueryResult<Event, Position>, DataError>;
	/**
	 * Appends all of the events or none. A condition with an item that names
	 * no tag is a defect, refused before anything is written.
	 */
	readonly appendIf: (
		events: ReadonlyArray<TaggedEvent<Event>>,
		condition?: AppendCondition<Position>,
		metadata?: EventMetadata,
	) => Effect.Effect<
		ReadonlyArray<TaggedSequencedEvent<Event, Position>>,
		DataError | AppendConditionFailed | ConditionTooLarge
	>;
}

/**
 * What a decision needs to know, as a state folded from the events one query
 * matches. The same query is the condition of the append, so the decision
 * holds only if none of those events changed in between.
 */
export interface Decision<State, Event> {
	readonly query: EventQuery;
	readonly initial: State;
	readonly evolve: (state: State, event: Event) => State;
}

/**
 * Reads the decision's events, folds them, asks `choose` what to append, and
 * appends it on the condition that nothing the query matches was appended
 * since the read. Losing that race fails with `AppendConditionFailed`; retry
 * the whole call to decide again on the new state.
 */
export const decide = <State, Event, Position, E = never, R = never>(
	store: TaggedEventStore<Event, Position>,
	decision: Decision<State, Event>,
	choose: (
		state: State,
	) => Effect.Effect<ReadonlyArray<TaggedEvent<Event>>, E, R>,
	metadata: EventMetadata = emptyMetadata,
): Effect.Effect<
	ReadonlyArray<TaggedSequencedEvent<Event, Position>>,
	E | DataError | AppendConditionFailed | ConditionTooLarge,
	R
> =>
	Effect.gen(function* () {
		const { events, position } = yield* store.query(decision.query);

		const state = events.reduce(
			(current, { event }) => decision.evolve(current, event),
			decision.initial,
		);

		const chosen = yield* choose(state);

		if (chosen.length === 0) return [];

		return yield* store.appendIf(
			chosen,
			{ failIfEventsMatch: decision.query, after: position },
			metadata,
		);
	});
