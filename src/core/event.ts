import type { Effect, Schema } from "effect";
import type { BatchStatement } from "../eventstore-sqlite";
import type { DataError } from "./types";

/**
 * A handler may return a thunk; the bus defers it until after the transaction
 * commits.
 */
export type PostCommitAction<R> = () => Effect.Effect<void, never, R>;

export interface Tagged {
	readonly _tag: string;
}

export interface EventHandlerDef<E extends Tagged, R = never> {
	readonly eventTag: E["_tag"];
	readonly eventSchema: Schema.Schema<E>;
	readonly handler: (
		event: E,
		// biome-ignore lint/suspicious/noConfusingVoidType: Effect handlers return void or a post-commit action
	) => Effect.Effect<void | PostCommitAction<R>, DataError, R>;
}

/**
 * The tag is passed explicitly and checked against the schema's literal, so
 * dispatch never depends on reflecting into Schema's AST.
 */
export interface StatementHandlerOutput<R = never> {
	readonly statements: ReadonlyArray<BatchStatement>;
	readonly postCommit?: PostCommitAction<R>;
}

export type StatementHandlerResult<R = never> =
	| ReadonlyArray<BatchStatement>
	| StatementHandlerOutput<R>;

export interface StatementEventHandlerDef<E extends Tagged, R = never> {
	readonly eventTag: E["_tag"];
	readonly eventSchema: Schema.Schema<E>;
	readonly handler: (
		event: E,
	) => Effect.Effect<StatementHandlerResult<R>, DataError, R>;
}

export function statementEventHandler<E extends Tagged, R = never>(
	eventSchema: Schema.Schema<E>,
	eventTag: E["_tag"],
	handler: (event: E) => Effect.Effect<StatementHandlerResult<R>, DataError, R>,
): StatementEventHandlerDef<E, R> {
	return { eventTag, eventSchema, handler };
}

export function eventHandler<E extends Tagged, R = never>(
	eventSchema: Schema.Schema<E>,
	eventTag: E["_tag"],
	handler: (
		event: E,
		// biome-ignore lint/suspicious/noConfusingVoidType: Effect handlers return void or a post-commit action
	) => Effect.Effect<void | PostCommitAction<R>, DataError, R>,
): EventHandlerDef<E, R> {
	return { eventTag, eventSchema, handler };
}
