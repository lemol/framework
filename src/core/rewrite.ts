import { Effect, type Schema } from "effect";
import { type Projection, projectionVersionName } from "./projection";
import type { StoredEvent } from "./stored";

/**
 * Rewriting stored payloads on purpose: the contract every store's
 * `rewriteEvents` keeps. A rewrite changes an event's payload and nothing
 * else, works in bounded batches while the system runs, keeps its place so it
 * can be stopped and started again, and leaves a record of each change with
 * the payload's hash before and after, never the payload.
 *
 * @module core/rewrite
 */

/**
 * Which stored events a rewrite reads: one aggregate, a list of event ids,
 * one event type (of one aggregate type, when given) or a whole source.
 */
export type RewriteSelect =
	| {
			readonly aggregate: {
				readonly aggregateType: string;
				readonly aggregateId: string;
			};
	  }
	| { readonly eventIds: ReadonlyArray<string> }
	| { readonly eventType: string; readonly aggregateType?: string | undefined }
	| { readonly source: { readonly aggregateType: string } };

/** A new payload, or `undefined` to leave the event as it is. */
export type RewriteAnswer = Schema.Json | undefined;

/**
 * Given the stored event, with its payload as stored (protected values still
 * sealed), answers with the payload to store in its place, or `undefined` to
 * leave it. A payload equal to the stored one leaves it too.
 */
export type RewriteTransform<E = never, R = never> = (
	event: StoredEvent,
) => RewriteAnswer | Effect.Effect<RewriteAnswer, E, R>;

export interface RewriteEventsOptions<E = never, R = never> {
	readonly select: RewriteSelect;
	readonly transform: RewriteTransform<E, R>;
	/** Why: kept in each record. It names the request, never the person. */
	readonly reason: string;
	/** By whom: kept in each record. */
	readonly actor: string;
	/**
	 * The name the rewrite keeps its place under. Started again under the
	 * same name, it goes on from where it stopped and reads no event it has
	 * already passed. Defaults to one made of `select` and `reason`, so the
	 * same rewrite started again resumes.
	 */
	readonly run?: string | undefined;
	/** How many events are read, and written in one commit, at a time. */
	readonly batchSize?: number | undefined;
	/**
	 * The projections to tell stale: each one that reads an event type the
	 * rewrite changed is named in the answer.
	 */
	readonly projections?: ReadonlyArray<Projection<any, any>> | undefined;
	/**
	 * Where each aggregate type keeps its snapshots: a changed event's
	 * aggregate loses its snapshot rows in the same commit.
	 */
	readonly snapshots?: Readonly<Record<string, string>> | undefined;
}

/** An event type of an aggregate type, as a rewrite touched it. */
export interface RewrittenType {
	readonly aggregateType: string;
	readonly eventType: string;
}

export interface RewriteResult {
	/** How many events the run has changed, every start of it counted. */
	readonly rewritten: number;
	/**
	 * The projections, by the name each keeps its place under, that read an
	 * event type the run changed: each is stale until rebuilt.
	 */
	readonly stale: ReadonlyArray<string>;
}

export const DEFAULT_REWRITE_BATCH_SIZE = 100;

/** The batch size given, checked, or the default. */
export const rewriteBatchSize = (size: number | undefined): number => {
	const batch = size ?? DEFAULT_REWRITE_BATCH_SIZE;

	if (!Number.isInteger(batch) || batch < 1) {
		throw new RangeError(
			`A rewrite's batch size is a positive integer, not ${batch}`,
		);
	}

	return batch;
};

/** The name a rewrite keeps its place under: see `RewriteEventsOptions.run`. */
export const rewriteRunName = (
	options: Pick<RewriteEventsOptions<any, any>, "run" | "select" | "reason">,
): string =>
	options.run ??
	JSON.stringify({ select: selectKey(options.select), reason: options.reason });

const selectKey = (select: RewriteSelect): unknown => {
	if ("aggregate" in select) {
		return {
			aggregateType: select.aggregate.aggregateType,
			aggregateId: select.aggregate.aggregateId,
		};
	}

	if ("eventIds" in select) return { eventIds: select.eventIds.toSorted() };

	if ("eventType" in select) {
		return {
			eventType: select.eventType,
			aggregateType: select.aggregateType ?? null,
		};
	}

	return { aggregateType: select.source.aggregateType };
};

/** Runs a transform, whichever way it answers. */
export const answerOf = <E, R>(
	transform: RewriteTransform<E, R>,
	event: StoredEvent,
): Effect.Effect<RewriteAnswer, E, R> =>
	Effect.suspend(() => {
		const answer = transform(event);

		return Effect.isEffect(answer)
			? (answer as Effect.Effect<RewriteAnswer, E, R>)
			: Effect.succeed(answer as RewriteAnswer);
	});

/** One key per touched type, so a set holds each once. */
export const rewrittenTypeKey = (type: RewrittenType): string =>
	JSON.stringify([type.aggregateType, type.eventType]);

/**
 * The projections that read one of the types a rewrite changed, by the name
 * each keeps its place under, in the order given.
 */
export const staleProjections = (
	projections: ReadonlyArray<Projection<any, any>>,
	touched: ReadonlyArray<RewrittenType>,
): ReadonlyArray<string> => {
	const names = projections
		.filter((projection) =>
			projection.sources.some((source) =>
				touched.some(
					(type) =>
						source.aggregateType === type.aggregateType &&
						source.eventTypes.includes(type.eventType),
				),
			),
		)
		.map((projection) =>
			projectionVersionName(projection.name, projection.version),
		);

	return [...new Set(names)];
};
