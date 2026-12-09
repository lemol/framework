import type { Context, Effect, Result, Schema } from "effect";
import { rememberFrameworkError } from "./diagnostics";
import type { SubjectForgotten } from "./payload";

export interface Aggregate<Id, State> {
	readonly id: Id;
	readonly version: number;
	readonly state: State;
}

export interface WorkflowResult<Id, State, Event> {
	readonly events: ReadonlyArray<Event>;
	readonly aggregate: Aggregate<Id, State>;
}

export interface ConcurrencyConflict {
	readonly _tag: "ConcurrencyConflict";
	readonly message: string;
	readonly aggregateId: string;
	readonly expectedVersion: number;
	readonly cause: unknown;
}

export interface SerializationError {
	readonly _tag: "SerializationError";
	readonly message: string;
	readonly cause: unknown;
}

export interface StorageError {
	readonly _tag: "StorageError";
	readonly message: string;
	readonly cause: unknown;
}

export interface ConstraintViolation {
	readonly _tag: "ConstraintViolation";
	readonly message: string;
	/** The `table.column` the driver named, for callers that want to say which
	 * value collided rather than echoing SQL at the user. For a composite
	 * `UNIQUE` the driver emits a comma-separated list (`pair.a, pair.b`). */
	readonly constraint: string;
	readonly cause: unknown;
}

/**
 * An aggregate's events — and its snapshot — are gone for good: it was
 * tombstoned, and the id is reserved. The domain should have said goodbye
 * with an event of its own before the tombstone; the store does not check
 * for one, since it cannot know the domain's closing shape.
 */
export interface StreamDeleted {
	readonly _tag: "StreamDeleted";
	readonly message: string;
	readonly aggregateId: string;
}

/** The SQLite event store predates the lifecycle schema. */
export interface LifecycleMigrationRequired {
	readonly _tag: "LifecycleMigrationRequired";
	readonly message: string;
}

export const lifecycleMigrationRequired = (): LifecycleMigrationRequired => ({
	_tag: "LifecycleMigrationRequired",
	message:
		"Upgrade the event store with makeSqliteLifecycleMigrationSql (or makeD1LifecycleMigrationSql for D1)",
});

export type DataError =
	| ConcurrencyConflict
	| SerializationError
	| StorageError
	| ConstraintViolation
	| StreamDeleted
	| LifecycleMigrationRequired
	| SubjectForgotten;

export const concurrencyConflict = (
	aggregateId: string,
	expectedVersion: number,
	cause: unknown,
): ConcurrencyConflict =>
	rememberFrameworkError({
		_tag: "ConcurrencyConflict",
		message: `Concurrency conflict on aggregate ${aggregateId}: expected version ${expectedVersion}`,
		aggregateId,
		expectedVersion,
		cause,
	});

export const serializationError = (
	message: string,
	cause: unknown,
): SerializationError => ({ _tag: "SerializationError", message, cause });

export const storageError = (message: string, cause: unknown): StorageError =>
	rememberFrameworkError({ _tag: "StorageError", message, cause });

export const constraintViolation = (
	constraint: string,
	cause: unknown,
): ConstraintViolation =>
	rememberFrameworkError({
		_tag: "ConstraintViolation",
		message: `Constraint violated: ${constraint}`,
		constraint,
		cause,
	});

export const isConcurrencyConflict = (
	error: DataError,
): error is ConcurrencyConflict => error._tag === "ConcurrencyConflict";

export const streamDeleted = (aggregateId: string): StreamDeleted => ({
	_tag: "StreamDeleted",
	message: `Aggregate ${aggregateId} was tombstoned: its events are gone and its id is reserved`,
	aggregateId,
});

export const isStreamDeleted = (error: DataError): error is StreamDeleted =>
	error._tag === "StreamDeleted";

/**
 * Stored alongside every event: `correlationId` groups everything caused by one
 * root dispatch, `causationId` names the command that produced this event.
 */
export interface EventMetadata {
	readonly correlationId: string;
	readonly causationId: string | null;
	readonly actor: string | null;
}

export const emptyMetadata: EventMetadata = {
	correlationId: "",
	causationId: null,
	actor: null,
};

export type RepositoryResult<T> = Result.Result<T, DataError>;

export interface AggregateLoader<Id, State> {
	readonly load: (id: Id) => RepositoryResult<Aggregate<Id, State>>;
}

export interface Repository<Id, State, Event> extends AggregateLoader<
	Id,
	State
> {
	/** What a bus counts the events it commits by. */
	readonly aggregateType?: string | undefined;

	readonly save: (
		id: Id,
		expectedVersion: number,
		events: ReadonlyArray<Event>,
		metadata: EventMetadata,
	) => RepositoryResult<void>;

	/**
	 * The body is a thunk rather than an `Effect` because the driver only holds
	 * the transaction open for the synchronous duration of the call — an `Effect`
	 * signature would promise to run suspending work it cannot actually run.
	 * Returning a `Result` lets a typed failure roll the transaction back without
	 * being flattened into a defect.
	 */
	readonly transaction: <A, E>(
		body: () => Result.Result<A, E>,
	) => Result.Result<A, E | DataError>;
}

/**
 * The same contract for a store whose driver suspends: Postgres, or SQLite
 * behind an async client. A transaction is not a method here because an
 * `Effect` already carries one in its context — the store's client wraps the
 * whole unit of work instead.
 */
export interface EffectRepository<Id, State, Event> {
	/** What a bus counts the events it commits by. */
	readonly aggregateType?: string | undefined;

	readonly load: (id: Id) => Effect.Effect<Aggregate<Id, State>, DataError>;

	readonly save: (
		id: Id,
		expectedVersion: number,
		events: ReadonlyArray<Event>,
		metadata: EventMetadata,
	) => Effect.Effect<void, DataError>;
}

/** Either shape; a workflow is written against whichever its store offers. */
export type AnyRepository<Id, State, Event> =
	| Repository<Id, State, Event>
	| EffectRepository<Id, State, Event>;

/** Rewrites one stored payload from `fromVersion` to `fromVersion + 1`. */
export type Upcaster = (payload: Schema.Json) => Schema.Json;

/**
 * Keyed by event type, then by the schema version being upgraded *from*. A
 * missing step for a version that needs upgrading is a hard error, not a silent
 * pass-through — an unmigratable event must be loud.
 */
export type UpcasterRegistry = Readonly<
	Record<string, Readonly<Record<number, Upcaster>>>
>;

// MODEL

export type Evolve<State, Event> = (state: State, event: Event) => State;

export type Decide<State, Command, Event, Error> = (
	state: State,
	command: Command,
) => Result.Result<ReadonlyArray<Event>, Error>;

export interface AggregateModel<
	Id,
	State,
	Event,
	Error,
	Command,
	Repo extends AnyRepository<Id, State, Event>,
	EventEncoded = Schema.Json,
> {
	readonly commands: Schema.Schema<Command>;
	readonly events: Schema.Codec<Event, EventEncoded>;
	readonly evolve: Evolve<State, Event>;
	readonly decide: Decide<State, Command, Event, Error>;
	readonly repositoryService: Context.Service<Repo, Repo>;
}
