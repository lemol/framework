import { Context, type Effect } from "effect";
import type { AppendConditionFailed, ConditionTooLarge } from "./boundary";
import type { Tagged } from "./event";
import type { DataError, DispatchContext } from "./types";
import type {
	DecisionWorkflowDef,
	WorkflowDef,
	WorkflowInternalError,
} from "./workflow";

/**
 * What a dispatch can fail with. A decision workflow that loses its race
 * fails with `AppendConditionFailed`, which a bus with a `conflictRetry`
 * schedule retries; a condition wider than the store's limit fails with
 * `ConditionTooLarge` instead of writing anything.
 */
export type BusError<Error> =
	| WorkflowInternalError
	| DataError
	| AppendConditionFailed
	| ConditionTooLarge
	| Error;

/**
 * What a caller may say about a dispatch. Every field lands in the metadata
 * stored with the events the dispatch produces — the events of every command
 * it cascades into, of a queued command wherever a worker runs it, and of the
 * commands a process manager answers those events with.
 *
 * Metadata is stored in the clear for as long as its event lives: neither
 * encryption nor forgetting a subject reaches it, and only tombstoning the
 * aggregate removes it, with the events. Put ids and codes here, never
 * personal data.
 */
export interface DispatchOptions {
	/** Who dispatches: an opaque id, such as `"agent-7"`, not an email address. */
	readonly actor?: string | undefined;
	/** Joins this dispatch to an existing chain instead of starting a new one. */
	readonly correlationId?: string | undefined;
	/** What caused the command; defaults to the command's own tag. */
	readonly causationId?: string | undefined;
	/**
	 * Why, and for whom: `purpose`, `lawfulBasis`, `consent`, `onBehalfOf`,
	 * `tenant`, or keys of the application's own. Commands the dispatch
	 * cascades into inherit it unchanged.
	 */
	readonly context?: DispatchContext | undefined;
}

/**
 * The one contract application code dispatches through. Which layer provides
 * it — SQLite, Postgres, a queue in front of either — is a wiring decision, so
 * code written against this interface moves between them unchanged.
 */
export interface CommandBus<
	Command,
	Error = never,
	Options extends DispatchOptions = DispatchOptions,
> {
	readonly dispatch: (
		command: Command,
		options?: Options,
	) => Effect.Effect<string, BusError<Error>>;
}

export const CommandBus = <Command, Error = never>(identifier = "CommandBus") =>
	Context.Service<CommandBus<Command, Error>>(identifier);

export type EventListener<Event = unknown, R = never> = (
	events: ReadonlyArray<Event>,
) => Effect.Effect<void, DataError, R>;

/**
 * `Id`, `State` and `Event` are unavoidably `any`: one registry holds workflows
 * for heterogeneous aggregates, and a repository is invariant in its id type so
 * `unknown` would reject every real repository. `Command`, `Error` and `R` are
 * all pinned, which is what the registry actually needs to check.
 */
export type AnyWorkflowDef<Command, NextCommand, Error, R> =
	| WorkflowDef<any, any, any, Error, Command, any, R, NextCommand>
	| DecisionWorkflowDef<any, any, Error, Command, any, R>;

/**
 * Keyed by command tag, so a command with no workflow — or a workflow filed
 * under the wrong tag — is a compile error rather than a runtime dispatch miss.
 */
export type WorkflowRegistry<Command extends Tagged, Error, R> = {
	readonly [T in Command["_tag"]]: AnyWorkflowDef<
		Extract<Command, { readonly _tag: T }>,
		Command,
		Error,
		R
	>;
};
