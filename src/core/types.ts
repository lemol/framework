import {
	type Context,
	type Effect,
	Predicate,
	type Result,
	type Schema,
} from "effect";
import type { AccessNotDeclared } from "./access";
import { rememberFrameworkError } from "./diagnostics";
import type { OnHold, ProcessingRestricted } from "./forget";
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
	| SubjectForgotten
	| AccessNotDeclared
	| ProcessingRestricted
	| OnHold;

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

/** A context value: an id or a code, never a document. */
export type ContextValue = string | number | boolean | null;

/** The six grounds GDPR Article 6 allows processing on. */
export type LawfulBasis =
	| "consent"
	| "contract"
	| "legal-obligation"
	| "vital-interests"
	| "public-task"
	| "legitimate-interests";

/**
 * Why a dispatch happens and for whom: a flat record the application chooses,
 * stored in the clear with every event the dispatch produces, for as long as
 * the event lives. Put ids and codes here, never personal data itself. A key
 * whose value is `undefined` is left out, as is one whose value does not fit:
 * a well-known key of another type, or a number JSON cannot hold.
 */
export interface DispatchContext {
	/** What the change is for: `"support-request"`, `"billing"`. */
	readonly purpose?: string | undefined;
	/** The ground the change is made on. */
	readonly lawfulBasis?: LawfulBasis | undefined;
	/** The id of the consent record relied on — not its text. */
	readonly consent?: string | undefined;
	/** The opaque id of the person the actor acts for. */
	readonly onBehalfOf?: string | undefined;
	/** The tenant the change belongs to. */
	readonly tenant?: string | undefined;
	/** Any other key the application needs, with a scalar value. */
	readonly [key: string]: ContextValue | undefined;
}

/** A `DispatchContext` as it is stored: every key it holds has a value. */
export interface EventContext {
	readonly purpose?: string;
	readonly lawfulBasis?: LawfulBasis;
	readonly consent?: string;
	readonly onBehalfOf?: string;
	readonly tenant?: string;
	readonly [key: string]: ContextValue;
}

/**
 * Stored alongside every event: `correlationId` groups everything caused by one
 * root dispatch, `causationId` names the command that produced this event,
 * `actor` is the opaque id of who dispatched it, and `context` says why and
 * for whom. A context with no keys is not stored. Metadata is never encrypted
 * and forgetting a subject does not erase it: it lives as long as its event,
 * and goes only with a tombstoned aggregate's events.
 */
export interface EventMetadata {
	readonly correlationId: string;
	readonly causationId: string | null;
	readonly actor: string | null;
	readonly context?: EventContext;
}

/** Metadata as `eventMetadata` reads it: the context is always there. */
export interface ReadMetadata extends EventMetadata {
	readonly context: EventContext;
}

export const emptyMetadata: EventMetadata = {
	correlationId: "",
	causationId: null,
	actor: null,
};

const lawfulBases: ReadonlySet<unknown> = new Set<LawfulBasis>([
	"consent",
	"contract",
	"legal-obligation",
	"vital-interests",
	"public-task",
	"legitimate-interests",
]);

/** What each well-known key must hold; any other key holds a scalar. */
const wellKnown: { readonly [key: string]: (value: unknown) => boolean } = {
	purpose: Predicate.isString,
	lawfulBasis: (value) => lawfulBases.has(value),
	consent: Predicate.isString,
	onBehalfOf: Predicate.isString,
	tenant: Predicate.isString,
};

/** A number JSON cannot hold — `NaN` or an infinity — is not a value. */
const isContextValue = (value: unknown): value is ContextValue =>
	value === null ||
	Predicate.isString(value) ||
	Number.isFinite(value) ||
	Predicate.isBoolean(value);

const isKept = (key: string, value: unknown): value is ContextValue =>
	Object.hasOwn(wellKnown, key)
		? wellKnown[key]!(value)
		: isContextValue(value);

/**
 * The keys of `context` whose value fits: a well-known key the type it is
 * documented with, any other a scalar JSON can hold. The rest are dropped,
 * on the way in and on the way out alike. Built with `Object.fromEntries`,
 * so a key such as `__proto__` stays an own key.
 */
const contextOf = (context: unknown): EventContext => {
	if (!Predicate.isObject(context) || Array.isArray(context)) return {};

	return Object.fromEntries(
		Object.entries(context).filter(([key, value]) => isKept(key, value)),
	) as EventContext;
};

/**
 * A context as it is stored: its undefined keys dropped, and `undefined`
 * when no key is left.
 */
export const storedContext = (
	context: DispatchContext | EventContext | undefined,
): EventContext | undefined => {
	const kept = contextOf(context);

	return Object.keys(kept).length === 0 ? undefined : kept;
};

/**
 * The metadata a store is handed: the context left out when it holds
 * nothing, so a dispatch without one stores the three fields it always did.
 */
export const makeEventMetadata = (
	metadata: Omit<EventMetadata, "context"> & {
		readonly context?: DispatchContext | EventContext | undefined;
	},
): EventMetadata => {
	const base = {
		correlationId: metadata.correlationId,
		causationId: metadata.causationId,
		actor: metadata.actor,
	};

	const context = storedContext(metadata.context);

	return context === undefined ? base : { ...base, context };
};

/**
 * Reads the metadata off a stored event, whichever version of the framework
 * wrote it: a row with no context — every row before contexts — reads with an
 * empty one, and a field that is missing or not what it should be reads as
 * absent.
 */
export const eventMetadata = (stored: {
	readonly metadata: unknown;
}): ReadMetadata => {
	const raw: { readonly [key: string]: unknown } = Predicate.isObject(
		stored.metadata,
	)
		? stored.metadata
		: {};

	return {
		correlationId: Predicate.isString(raw.correlationId)
			? raw.correlationId
			: "",
		causationId: Predicate.isString(raw.causationId) ? raw.causationId : null,
		actor: Predicate.isString(raw.actor) ? raw.actor : null,
		context: contextOf(raw.context),
	};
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
