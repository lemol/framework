import {
	Cause,
	Context,
	Duration,
	Effect,
	Layer,
	Metric,
	Predicate,
	Redacted,
} from "effect";
import { UniqueViolation, isSqlError } from "effect/sql/SqlError";

/**
 * Every span a store records, by the same name on every store. An exporter
 * is the application's to provide: with none, these cost next to nothing.
 */
export const Spans = {
	/** A dispatch, with every command it cascades into. `command`. */
	dispatch: "CommandBus.dispatch",
	/** Committing a dispatch's batch of statements, on an asynchronous SQLite. `statement.count`. */
	commit: "CommandBus.commit",
	/** One event handler of a dispatch. `event.type`. */
	handle: "EventHandler.handle",
	/** `aggregate.type`, `aggregate.id`. */
	load: "Repository.load",
	/** `aggregate.type`, `aggregate.id`, `aggregate.version` (the expected one), `event.count`. */
	append: "Repository.append",
	/** A read of the log in order. `event.count`. */
	readAll: "EventStoreReader.readAll",
	readStream: "EventStoreReader.readStream",
	/**
	 * A projection applied in the dispatch that wrote its events: per event on
	 * Postgres (`projection`, `event.type`), per catch-up on SQLite
	 * (`projection`, `event.count`).
	 */
	project: "Projection.apply",
	/**
	 * One batch of a consumer behind a checkpoint: a subscription, projector
	 * or process manager. `subscription`, `event.count`, `outcome`.
	 */
	step: "Subscription.step",
	/** A queued message handed to its consumer. `queue`, `message.id`, `message.attempts`. */
	deliver: "Outbox.deliver",
} as const;

/** The span attributes, by the same key on every store. */
export const SpanAttributes = {
	command: "command",
	aggregateType: "aggregate.type",
	aggregateId: "aggregate.id",
	aggregateVersion: "aggregate.version",
	eventCount: "event.count",
	eventType: "event.type",
	statementCount: "statement.count",
	projection: "projection",
	subscription: "subscription",
	outcome: "outcome",
	queue: "queue",
	messageId: "message.id",
	messageAttempts: "message.attempts",
} as const;

/** What metrics are split by: one of these each, never more. */
export const MetricAttributes = {
	aggregateType: "aggregate_type",
	command: "command",
	subscription: "subscription",
	queue: "queue",
} as const;

/**
 * Every metric a store records, through Effect's `Metric`, so whatever
 * exporter the application installs reads them. The attribute each one is
 * split by is in its description.
 */
export const Metrics = {
	eventsAppended: Metric.counter("framework_events_appended", {
		description:
			"Events committed by a bus, by aggregate_type. Counted once the dispatch commits; a dispatch that joins a caller's transaction is not counted.",
		incremental: true,
	}),
	dispatchConflicts: Metric.counter("framework_dispatch_conflicts", {
		description:
			"Dispatch attempts that lost a race for an aggregate's next version, by command.",
		incremental: true,
	}),
	dispatchRetries: Metric.counter("framework_dispatch_retries", {
		description: "Dispatches run again after a conflict, by command.",
		incremental: true,
	}),
	eventsHandled: Metric.counter("framework_subscription_events_handled", {
		description:
			"Events a consumer behind a checkpoint handled and committed, by subscription.",
		incremental: true,
	}),
	batchesFailed: Metric.counter("framework_subscription_batches_failed", {
		description:
			"Batches of a consumer behind a checkpoint that failed, by subscription. Nothing a failed batch did is kept.",
		incremental: true,
	}),
	deadLetters: Metric.counter("framework_subscription_dead_letters", {
		description:
			"Events a subscription gave up on and parked, by subscription.",
		incremental: true,
	}),
	parkedAggregates: Metric.counter("framework_subscription_parked_aggregates", {
		description:
			"Aggregates a subscription parked after one of their events kept failing, by subscription.",
		incremental: true,
	}),
	lag: Metric.gauge("framework_subscription_lag_seconds", {
		description:
			"Age of the oldest committed event a subscription has not handled yet, by subscription; 0 when it has handled everything.",
	}),
	horizonAge: Metric.gauge("framework_horizon_age_seconds", {
		description:
			"How long the oldest open transaction that has written has been open, which every consumer of the log waits behind; 0 when none is.",
	}),
	queueDepth: Metric.gauge("framework_queue_depth", {
		description:
			"Messages of a queue not done yet, waiting or being delivered, by queue.",
	}),
} as const;

/** Adds `amount` to a metric, split by one attribute. */
export const count = (
	metric: Metric.Metric<number, unknown>,
	attribute: string,
	value: string,
	amount = 1,
): Effect.Effect<void> =>
	amount === 0
		? Effect.void
		: Metric.update(
				Metric.withAttributes(metric, { [attribute]: value }),
				amount,
			);

/** Sets a gauge in seconds, split by one attribute, or by none. */
export const setSeconds = (
	gauge: Metric.Metric<number, unknown>,
	duration: Duration.Duration,
	attribute?: readonly [string, string],
): Effect.Effect<void> =>
	Metric.update(
		attribute
			? Metric.withAttributes(gauge, { [attribute[0]]: attribute[1] })
			: gauge,
		Duration.toMillis(duration) / 1000,
	);

/** Adds `amount` events of one aggregate type to a dispatch's tally. */
export const tally = (
	appended: Map<string, number>,
	aggregateType: string,
	amount: number,
): void => {
	appended.set(aggregateType, (appended.get(aggregateType) ?? 0) + amount);
};

/** Counts what a dispatch committed, from its tally. */
export const countAppended = (
	appended: ReadonlyMap<string, number>,
): Effect.Effect<void> =>
	Effect.forEach(
		appended,
		([aggregateType, events]) =>
			count(
				Metrics.eventsAppended,
				MetricAttributes.aggregateType,
				aggregateType,
				events,
			),
		{ discard: true },
	);

// ---------------------------------------------------------------------------
// Failure text
// ---------------------------------------------------------------------------

/**
 * Controls what a consumer stores and logs when handling fails.
 *
 * - `"full"` (default): `Cause.pretty(cause)`. A consumer of protected data
 *   left on `"full"` can still store values from a driver's error (such as a
 *   failed cast or unique-constraint detail) or a handler's error message.
 * - `"safe"`: keeps only what cannot hold a value — error tags, framework
 *   messages that hold no personal data, a SQL error's SQLSTATE/code and
 *   constraint name without its detail, and for anything else its class name.
 * - `(cause) => string`: custom formatter.
 */
export type FailureText =
	| "safe"
	| "full"
	| ((cause: Cause.Cause<unknown>) => string);

const FormattedFailureSymbol = Symbol.for(
	"@lemol/framework/core/FormattedFailure",
);

interface FormattedFailure extends Error {
	readonly [FormattedFailureSymbol]: true;
}

/**
 * Wraps already-formatted failure text so a queue store's `Cause.pretty`
 * writes it verbatim and downstream log handlers do not re-sanitize it.
 */
export const formattedFailure = (text: string): Error => {
	const error = new Error(text) as FormattedFailure;

	error.name = "Failure";
	error.stack = text;
	Object.defineProperty(error, FormattedFailureSymbol, { value: true });

	return error;
};

export const isFormattedFailure = (value: unknown): value is FormattedFailure =>
	Predicate.isObject(value) && FormattedFailureSymbol in value;

const SQL_STATE = /^[0-9A-Z]{5}$/;
const SQLITE_CODE = /^SQLITE_[A-Z0-9_]+$/;

const sqlCodeOf = (value: unknown, depth = 0): string | undefined => {
	if (!Predicate.isObject(value) || depth > 2) return undefined;

	const fields = value as {
		readonly code?: unknown;
		readonly errno?: unknown;
		readonly cause?: unknown;
	};

	for (const candidate of [fields.code, fields.errno]) {
		if (
			Predicate.isString(candidate) &&
			(SQL_STATE.test(candidate) ||
				SQLITE_CODE.test(candidate) ||
				candidate === "ERR_SQLITE_ERROR")
		) {
			return candidate;
		}
	}

	return sqlCodeOf(fields.cause, depth + 1);
};

/**
 * A constraint name the driver itself supplied (`constraint` or
 * `constraint_name`), without ever reparsing a message. Kept verbatim —
 * quoted identifiers carry whitespace and punctuation — except for the
 * driver's own placeholder for "no name".
 */
const constraintFieldOf = (value: unknown, depth = 0): string | undefined => {
	if (!Predicate.isObject(value) || depth > 2) return undefined;

	const fields = value as {
		readonly constraint?: unknown;
		readonly constraint_name?: unknown;
		readonly cause?: unknown;
	};

	for (const candidate of [fields.constraint, fields.constraint_name]) {
		if (Predicate.isString(candidate)) {
			const trimmed = candidate.trim();

			if (trimmed.length > 0 && trimmed !== "unknown") return trimmed;
		}
	}

	return constraintFieldOf(fields.cause, depth + 1);
};

const SQLITE_UNIQUE_STRING_CODES = new Set([
	"SQLITE_CONSTRAINT_UNIQUE",
	"SQLITE_CONSTRAINT_PRIMARYKEY",
]);

const SQLITE_UNIQUE_NUMERIC_CODES = new Set([2067, 1555]);

const SQLITE_UNIQUE_PREFIX = "UNIQUE constraint failed:";

const sqliteNumericCodeOf = (value: object): number | undefined => {
	const fields = value as {
		readonly errcode?: unknown;
		readonly errno?: unknown;
	};

	for (const candidate of [fields.errcode, fields.errno]) {
		if (typeof candidate === "number" && Number.isInteger(candidate)) {
			return candidate;
		}
	}

	return undefined;
};

/**
 * Whether the error is a driver-verified SQLite uniqueness failure: the
 * extended code says unique (2067) or primary key (1555), the way
 * `uniqueConstraintOf` reads it. `bun:sqlite` reports the code by name and
 * the extended result in `errno`; `node:sqlite` reports `ERR_SQLITE_ERROR`
 * with the extended result in `errcode`. Anything else — a trigger's
 * `RAISE(ABORT, ...)` (1811), a PG-shaped code on a plain error — is not
 * one, even when its message repeats the unique-violation wording.
 */
const isVerifiedSqliteUnique = (value: unknown): value is object => {
	if (!Predicate.isObject(value)) return false;

	const fields = value as { readonly code?: unknown };

	if (
		Predicate.isString(fields.code) &&
		SQLITE_UNIQUE_STRING_CODES.has(fields.code)
	) {
		return true;
	}

	const numeric = sqliteNumericCodeOf(value);

	return numeric !== undefined && SQLITE_UNIQUE_NUMERIC_CODES.has(numeric);
};

/**
 * The constraint a verified SQLite failure names: everything after the
 * `UNIQUE constraint failed:` prefix, verbatim. The driver spells quoted
 * identifiers without their quotes but with their whitespace and punctuation
 * intact (`customer table.customer email`, `customers2.email:primary`), and
 * a compound unique lists every column (`pair.a, pair.b`).
 */
const sqliteConstraintFromMessage = (value: object): string | undefined => {
	const message = (value as { readonly message?: unknown }).message;

	if (!Predicate.isString(message)) return undefined;

	const index = message.indexOf(SQLITE_UNIQUE_PREFIX);

	if (index === -1) return undefined;

	const trimmed = message.slice(index + SQLITE_UNIQUE_PREFIX.length).trim();

	return trimmed.length > 0 ? trimmed : undefined;
};

const classNameOf = (value: object): string => {
	const ctor = (value as { readonly constructor?: unknown }).constructor;

	if (Predicate.isFunction(ctor) && Predicate.isString(ctor.name)) {
		if (ctor.name.length > 0 && ctor.name !== "Object") return ctor.name;
	}

	if (value instanceof Error && value.name.length > 0) return value.name;

	return "Object";
};

const formatSafeValue = (value: unknown, depth = 0): string => {
	if (value === null) return "null";

	if (!Predicate.isObject(value)) return typeof value;

	if (isFormattedFailure(value)) return value.message;

	// A real driver error only: `isSqlError` checks the Effect symbol, while a
	// plain object carrying `_tag: "SqlError"` does not have it and falls
	// through to its tag below, without its message.
	if (isSqlError(value)) {
		const reason = value.reason;

		if (reason instanceof UniqueViolation) {
			const code = sqlCodeOf(reason) ?? "23505";
			const constraint =
				constraintFieldOf(reason) ??
				(isVerifiedSqliteUnique(reason.cause)
					? sqliteConstraintFromMessage(reason.cause)
					: undefined);

			return ["SqlError", code, constraint].filter(Boolean).join(" ");
		}

		const code = sqlCodeOf(reason);
		const constraint = constraintFieldOf(reason);

		if (code !== undefined || constraint !== undefined) {
			return ["SqlError", code, constraint].filter(Boolean).join(" ");
		}

		const reasonTag =
			Predicate.isObject(reason) &&
			Predicate.isString((reason as { readonly _tag?: unknown })._tag)
				? (reason as { readonly _tag: string })._tag
				: undefined;

		return reasonTag === undefined ? "SqlError" : `SqlError ${reasonTag}`;
	}

	if (Predicate.isTagged(value, "ConstraintViolation")) {
		const fields = value as {
			readonly constraint?: unknown;
			readonly cause?: unknown;
		};

		const cause = fields.cause;

		const verified =
			(cause !== undefined &&
				isSqlError(cause) &&
				cause.reason instanceof UniqueViolation) ||
			isVerifiedSqliteUnique(cause);

		if (!verified) return "ConstraintViolation";

		const code = isSqlError(cause)
			? (sqlCodeOf(cause.reason) ?? "23505")
			: sqlCodeOf(cause);

		const constraint =
			Predicate.isString(fields.constraint) &&
			fields.constraint.trim().length > 0 &&
			fields.constraint.trim() !== "unknown"
				? fields.constraint.trim()
				: isSqlError(cause)
					? constraintFieldOf(cause.reason)
					: Predicate.isObject(cause)
						? sqliteConstraintFromMessage(cause)
						: undefined;

		return ["ConstraintViolation", code, constraint].filter(Boolean).join(" ");
	}

	if (Predicate.isTagged(value, "StorageError")) {
		const cause = (value as { readonly cause?: unknown }).cause;

		if (cause !== undefined && depth < 3) {
			return `StorageError: ${formatSafeValue(cause, depth + 1)}`;
		}

		return "StorageError";
	}

	if (Predicate.isTagged(value, "ConcurrencyConflict")) {
		const expected = (value as { readonly expectedVersion?: unknown })
			.expectedVersion;

		return Predicate.isNumber(expected)
			? `ConcurrencyConflict: expected version ${expected}`
			: "ConcurrencyConflict";
	}

	if (Predicate.isTagged(value, "StreamDeleted")) return "StreamDeleted";

	const tag = (value as { readonly _tag?: unknown })._tag;

	// Framework states carry static diagnostics: the tag alone, never the
	// message. The subscription name interpolated into `SubscriptionRemoved`
	// (and `SubscriptionPaused`) is dropped under safe, and an application
	// object reusing one of these tags keeps only the tag as well.
	if (Predicate.isString(tag)) return tag;

	// A raw driver error behind a framework wrapper (for example a SQLite
	// primary-key failure inside a `StorageError`) may still name its
	// constraint, but only when the extended code verifies it as a uniqueness
	// failure. Anything else — including a PG-shaped code on a plain error —
	// keeps only its class name.
	if (isVerifiedSqliteUnique(value) && Predicate.isObject(value)) {
		const code = sqlCodeOf(value);
		const constraint = sqliteConstraintFromMessage(value);

		if (code !== undefined || constraint !== undefined) {
			return [classNameOf(value), code, constraint].filter(Boolean).join(" ");
		}
	}

	return classNameOf(value);
};

/**
 * Formats a `Cause` according to `mode`. One function decides what becomes
 * stored text or a log line across checkpoints, dead letters, parked
 * aggregates, outbox relays and command workers.
 */
export const formatFailure = (
	cause: Cause.Cause<unknown>,
	mode: FailureText = "full",
): string => {
	// If a cause already carries a pre-formatted failure (e.g. from an outbox
	// delivery wrapper), return its text verbatim without re-running the mode.
	if (cause.reasons.length === 1) {
		const only = cause.reasons[0];

		if (
			only !== undefined &&
			Cause.isFailReason(only) &&
			isFormattedFailure(only.error)
		) {
			return only.error.message;
		}
	}

	if (Predicate.isFunction(mode)) return mode(cause);

	if (mode === "full") return Cause.pretty(cause);

	if (cause.reasons.length === 0) return "Unknown";

	const parts: Array<string> = [];

	for (const reason of cause.reasons) {
		if (Cause.isFailReason(reason)) {
			parts.push(formatSafeValue(reason.error));
		} else if (Cause.isDieReason(reason)) {
			parts.push(formatSafeValue(reason.defect));
		} else {
			parts.push("Interrupted");
		}
	}

	return parts.join("; ");
};

// ---------------------------------------------------------------------------
// Aggregate id visibility (span attributes and log annotations)
// ---------------------------------------------------------------------------

/** How `aggregate.id` appears in span attributes and log annotations. */
export type AggregateIdMode = "plain" | "hashed" | "omit";

export interface ObservabilityOptions {
	/**
	 * How an aggregate's id appears in span attributes and log annotations:
	 * - `"plain"` (default): the id itself.
	 * - `"hashed"`: a keyed HMAC-SHA256 hex digest, so one aggregate can still
	 *   be followed across spans without exposing a natural key.
	 * - `"omit"`: omitted from spans and log annotations.
	 */
	readonly aggregateId?: AggregateIdMode | undefined;
	/**
	 * Key for `aggregateId: "hashed"`. When omitted, a random 32-byte key is
	 * generated once for the store, so spans in one process correlate without
	 * persisting the key. Supply a fixed key to correlate across processes.
	 */
	readonly aggregateIdKey?:
		| string
		| Uint8Array
		| Redacted.Redacted<string>
		| undefined;
}

export interface AggregateIdFormatter {
	readonly mode: AggregateIdMode;
	readonly format: (id: string) => string | undefined;
}

// Pure-TS SHA-256 (FIPS 180-4) and HMAC-SHA256 (RFC 2104) so keyed hashing
// stays synchronous and runtime-agnostic (Bun, Node, Cloudflare Workers).
const SHA256_K = new Uint32Array([
	0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1,
	0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3,
	0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
	0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
	0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147,
	0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
	0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
	0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
	0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
	0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
	0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
]);

const rotr = (value: number, bits: number): number =>
	(value >>> bits) | (value << (32 - bits));

const sha256 = (data: Uint8Array): Uint8Array => {
	const bitLen = data.length * 8;
	const paddedLen = Math.ceil((data.length + 9) / 64) * 64;
	const padded = new Uint8Array(paddedLen);

	padded.set(data);
	padded[data.length] = 0x80;

	const view = new DataView(padded.buffer);

	view.setUint32(paddedLen - 8, Math.floor(bitLen / 0x100000000), false);
	view.setUint32(paddedLen - 4, bitLen >>> 0, false);

	let h0 = 0x6a09e667;
	let h1 = 0xbb67ae85;
	let h2 = 0x3c6ef372;
	let h3 = 0xa54ff53a;
	let h4 = 0x510e527f;
	let h5 = 0x9b05688c;
	let h6 = 0x1f83d9ab;
	let h7 = 0x5be0cd19;

	const w = new Uint32Array(64);

	for (let offset = 0; offset < paddedLen; offset += 64) {
		for (let i = 0; i < 16; i += 1) {
			w[i] = view.getUint32(offset + i * 4, false);
		}

		for (let i = 16; i < 64; i += 1) {
			const s0 =
				rotr(w[i - 15]!, 7) ^ rotr(w[i - 15]!, 18) ^ (w[i - 15]! >>> 3);

			const s1 = rotr(w[i - 2]!, 17) ^ rotr(w[i - 2]!, 19) ^ (w[i - 2]! >>> 10);

			w[i] = (w[i - 16]! + s0 + w[i - 7]! + s1) >>> 0;
		}

		let a = h0;
		let b = h1;
		let c = h2;
		let d = h3;
		let e = h4;
		let f = h5;
		let g = h6;
		let h = h7;

		for (let i = 0; i < 64; i += 1) {
			const S1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
			const ch = (e & f) ^ (~e & g);
			const temp1 = (h + S1 + ch + SHA256_K[i]! + w[i]!) >>> 0;
			const S0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
			const maj = (a & b) ^ (a & c) ^ (b & c);
			const temp2 = (S0 + maj) >>> 0;

			h = g;
			g = f;
			f = e;
			e = (d + temp1) >>> 0;
			d = c;
			c = b;
			b = a;
			a = (temp1 + temp2) >>> 0;
		}

		h0 = (h0 + a) >>> 0;
		h1 = (h1 + b) >>> 0;
		h2 = (h2 + c) >>> 0;
		h3 = (h3 + d) >>> 0;
		h4 = (h4 + e) >>> 0;
		h5 = (h5 + f) >>> 0;
		h6 = (h6 + g) >>> 0;
		h7 = (h7 + h) >>> 0;
	}

	const out = new Uint8Array(32);
	const outView = new DataView(out.buffer);

	outView.setUint32(0, h0, false);
	outView.setUint32(4, h1, false);
	outView.setUint32(8, h2, false);
	outView.setUint32(12, h3, false);
	outView.setUint32(16, h4, false);
	outView.setUint32(20, h5, false);
	outView.setUint32(24, h6, false);
	outView.setUint32(28, h7, false);

	return out;
};

const utf8 = new TextEncoder();

const hmacSha256Hex = (key: Uint8Array, message: string): string => {
	const block = new Uint8Array(64);
	const normalized = key.length > 64 ? sha256(key) : key;

	block.set(normalized);

	const innerPad = new Uint8Array(64);
	const outerPad = new Uint8Array(64);

	for (let i = 0; i < 64; i += 1) {
		innerPad[i] = block[i]! ^ 0x36;
		outerPad[i] = block[i]! ^ 0x5c;
	}

	const msgBytes = utf8.encode(message);
	const innerInput = new Uint8Array(64 + msgBytes.length);

	innerInput.set(innerPad);
	innerInput.set(msgBytes, 64);

	const innerHash = sha256(innerInput);
	const outerInput = new Uint8Array(64 + 32);

	outerInput.set(outerPad);
	outerInput.set(innerHash, 64);

	const digest = sha256(outerInput);
	let hex = "";

	for (const byte of digest) {
		hex += byte.toString(16).padStart(2, "0");
	}

	return hex;
};

const keyBytesOf = (
	key: ObservabilityOptions["aggregateIdKey"],
): Uint8Array => {
	if (key === undefined) {
		const random = new Uint8Array(32);

		crypto.getRandomValues(random);

		return random;
	}

	if (key instanceof Uint8Array) return key;

	return utf8.encode(Redacted.isRedacted(key) ? Redacted.value(key) : key);
};

export const makeAggregateIdFormatter = (
	options: ObservabilityOptions = {},
): AggregateIdFormatter => {
	const mode = options.aggregateId ?? "plain";

	if (mode === "plain") return { mode, format: (id) => id };

	if (mode === "omit") return { mode, format: () => undefined };

	const key = keyBytesOf(options.aggregateIdKey);

	return { mode, format: (id) => hmacSha256Hex(key, id) };
};

export const AggregateIdVisibility = Context.Reference<AggregateIdFormatter>(
	"@lemol/framework/core/AggregateIdVisibility",
	{
		defaultValue: () => ({ mode: "plain", format: (id) => id }),
	},
);

/**
 * Configures how aggregate ids appear in span attributes and log annotations.
 * Store layers (`layerPg`, `layerSqlite`) install this automatically when
 * given `aggregateId`.
 */
export const layerObservability = (
	options: ObservabilityOptions = {},
): Layer.Layer<never> =>
	Layer.succeed(AggregateIdVisibility, makeAggregateIdFormatter(options));

/**
 * Adds `aggregate.id` to a span's attributes according to `formatter`: plain,
 * keyed hash, or omitted.
 */
export const aggregateSpanAttributes = (
	formatter: AggregateIdFormatter,
	id: string,
	attributes: Readonly<Record<string, unknown>>,
): Record<string, unknown> => {
	const formatted = formatter.format(id);

	return formatted === undefined
		? { ...attributes }
		: { ...attributes, [SpanAttributes.aggregateId]: formatted };
};
