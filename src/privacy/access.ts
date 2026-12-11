import {
	AccessCall,
	type AccessNotDeclared,
	type AccessWhat,
	AllowRestricted,
	type DataError,
	PolicyViolation,
	PrivacySettings,
	type ReadKind,
	ReadScope,
	accessKey,
	accessNotDeclared,
	storageError,
} from "@lemol/framework/core";
import {
	Clock,
	Context,
	DateTime,
	Effect,
	Fiber,
	Layer,
	Option,
	SynchronizedRef,
} from "effect";
import { randomUuid } from "#crypto";

/**
 * Who read a subject's protected data, when and why: one record per subject
 * and per call, written where a declared field is opened.
 *
 * What is recorded: a declared field opened outside a dispatch — a `load`
 * made by a query, `subjectEvents`, `exportSubject` — and whatever the
 * application states with `recordAccess`. What is not, by default: a
 * dispatch, whose events are its record, and a projector or a process
 * manager, which are the system and would write a record per event for
 * ever. `AccessLogOptions.record` turns each on. A read of a read model is
 * recorded only where the application calls `recordAccess`: the framework
 * cannot see it.
 *
 * Recording is on once an `AccessLog` is provided; without one, nothing is
 * recorded and nothing is required.
 *
 * @module privacy/access
 */

/** Who is reading, and why: an opaque actor id and one of the application's purpose codes. */
export interface Reader {
	readonly actor: string;
	readonly purpose: string;
}

/** One read of one subject's protected data. Ids and codes only. */
export interface AccessRecord {
	readonly id: string;
	/** Whose data was opened. */
	readonly subject: string;
	/** Null when the read was made outside `withAccess`. */
	readonly actor: string | null;
	readonly purpose: string | null;
	/** The purpose is one the access log marks as emergency access. */
	readonly emergency: boolean;
	readonly what: AccessWhat;
	/** The instant, as ISO. */
	readonly at: string;
	/** Which instance of the application made the read. */
	readonly instance: string;
	/** A query, or the system reading for itself where that is turned on. */
	readonly kind: ReadKind;
}

/** Which records to read back. Every field narrows; none lists them all. */
export interface AccessFilter {
	readonly subject?: string | undefined;
	readonly actor?: string | undefined;
	/** One purpose or any of several: an accounting leaves some out. */
	readonly purpose?: string | ReadonlyArray<string> | undefined;
	/** From this instant on, inclusive. */
	readonly from?: DateTime.DateTime.Input | undefined;
	/** Before this instant, exclusive. */
	readonly to?: DateTime.DateTime.Input | undefined;
	readonly emergency?: boolean | undefined;
}

/** `AccessFilter` with its instants in epoch millis, as a sink reads it. */
export interface AccessQuery {
	readonly subject?: string | undefined;
	readonly actor?: string | undefined;
	readonly purposes?: ReadonlyArray<string> | undefined;
	readonly fromMillis?: number | undefined;
	readonly toMillis?: number | undefined;
	readonly emergency?: boolean | undefined;
}

/**
 * Where records go: the `subject_access` table of `privacy-pg` or
 * `privacy-sqlite`, or one the application provides. `append` completes
 * before the read hands anything back; one that fails fails the read.
 *
 * Under a synchronous SQLite store `append` runs inside the store's
 * transaction with `Effect.runSync`, so it must complete synchronously.
 */
export interface AccessSink {
	readonly append: (
		records: ReadonlyArray<AccessRecord>,
	) => Effect.Effect<void, DataError>;
	/** Reads records back in the order they were written; absent, `accesses` fails. */
	readonly read?:
		| ((
				query: AccessQuery,
		  ) => Effect.Effect<ReadonlyArray<AccessRecord>, DataError>)
		| undefined;
}

export const AccessSink = Context.Service<AccessSink>(
	"@lemol/framework/privacy/AccessSink",
);

export interface AccessLogOptions {
	/**
	 * Fail a read that would be recorded with `AccessNotDeclared` when it is
	 * made outside `withAccess`. Off, such a read is recorded with no actor.
	 */
	readonly requireAccess?: boolean | undefined;
	/**
	 * Purposes that are emergency access. A read for one is always recorded,
	 * whatever `record` turns off, and `accesses({ emergency: true })` lists
	 * them for review.
	 */
	readonly emergencyPurposes?: ReadonlyArray<string> | undefined;
	/** Which reads are recorded: queries on, the system's off, by default. */
	readonly record?:
		| {
				readonly queries?: boolean | undefined;
				readonly dispatches?: boolean | undefined;
				readonly projectors?: boolean | undefined;
				readonly processManagers?: boolean | undefined;
		  }
		| undefined;
	/**
	 * Names this instance in every record. By default `HOSTNAME` and the
	 * process id where both exist, else a random id made once per log: name
	 * it where a record must lead back to a host.
	 */
	readonly instance?: string | undefined;
}

/** What `withAccess` puts in context. */
export interface CurrentReaderValue {
	readonly reader: Reader;
}

export const CurrentReader = Context.Reference<CurrentReaderValue | undefined>(
	"@lemol/framework/privacy/CurrentReader",
	{ defaultValue: () => undefined },
);

/** One subject's data opened in one aggregate, as a decode reports it. */
export interface OpenedData {
	readonly subject: string;
	readonly what: AccessWhat;
}

export interface AccessLog {
	/**
	 * Records what a decode opened, for the reader and the kind of read in
	 * context, once per call. Fails with `AccessNotDeclared` when a reader is
	 * required and there is none: the decode then hands nothing back.
	 */
	readonly opened: (
		opened: ReadonlyArray<OpenedData>,
	) => Effect.Effect<void, DataError>;
	/** A read the framework cannot see, stated by the application. */
	readonly record: (
		subject: string,
		what: AccessWhat,
	) => Effect.Effect<void, DataError>;
	readonly accesses: (
		filter: AccessFilter,
	) => Effect.Effect<ReadonlyArray<AccessRecord>, DataError>;
}

export const AccessLog = Context.Service<AccessLog>(
	"@lemol/framework/privacy/AccessLog",
);

/**
 * The container's host name and the process id where there are both — a
 * container sets `HOSTNAME` — else an id of its own, made once per log. A
 * Worker has neither, so name instances there.
 */
const defaultInstance = (): string => {
	const host = globalThis.process?.env?.HOSTNAME;
	const pid = globalThis.process?.pid;

	return host !== undefined && host !== "" && pid !== undefined
		? `${host}:${pid}`
		: randomUuid();
};

const millisOf = (
	input: DateTime.DateTime.Input | undefined,
): number | undefined =>
	input === undefined
		? undefined
		: DateTime.toEpochMillis(DateTime.makeUnsafe(input));

const recordedKind = (
	kind: ReadKind,
	record: AccessLogOptions["record"],
): boolean => {
	switch (kind) {
		case "query":
			return record?.queries ?? true;
		case "dispatch":
			return record?.dispatches ?? false;
		case "projector":
			return record?.projectors ?? false;
		case "process-manager":
			return record?.processManagers ?? false;
	}
};

/** The access log over the sink in context.
 * `requireAccess: false` or `record: { queries: false }` that weakens the
 * preset in force fails the layer build with `PolicyViolation`, naming the
 * setting, the source and the clause — the caller gets a finding at start,
 * not a quiet opt-out. */
export const makeAccessLog = Effect.fnUntraced(function* (
	options: AccessLogOptions = {},
) {
	const sink = yield* AccessSink;
	const instance = options.instance ?? defaultInstance();
	const givenEmergency = new Set(options.emergencyPurposes ?? []);
	const givenRequire = options.requireAccess;

	const presetAtBuild = yield* Effect.serviceOption(PrivacySettings);

	if (Option.isSome(presetAtBuild)) {
		const settings = presetAtBuild.value;
		const findings = [];

		if (givenRequire === false && settings.accessRequire() === true) {
			const clause = settings
				.describe()
				.find((entry) => entry.setting === "reads.reader")?.clause;

			findings.push({
				rule: "reads.reader",
				source: "access log",
				schema: "events" as const,
				event: "",
				path: "requireAccess",
				...(clause === undefined ? {} : { clause }),
				message: `access log sets requireAccess to false, which weakens the preset's required reader, under ${settings.preset.name}${clause === undefined ? "" : `: ${clause}`}`,
			});
		}

		if (
			options.record?.queries === false &&
			settings.requiresAccessLog() === true
		) {
			const clause = settings
				.describe()
				.find((entry) => entry.setting === "reads")?.clause;

			findings.push({
				rule: "reads",
				source: "access log",
				schema: "events" as const,
				event: "",
				path: "record.queries",
				...(clause === undefined ? {} : { clause }),
				message: `access log sets record.queries to false, which weakens the preset's recorded reads, under ${settings.preset.name}${clause === undefined ? "" : `: ${clause}`}`,
			});
		}

		if (findings.length > 0) {
			return yield* Effect.die(new PolicyViolation(findings));
		}
	}

	const write = (
		reader: Reader | undefined,
		kind: ReadKind,
		opened: ReadonlyArray<OpenedData>,
	): Effect.Effect<void, DataError> =>
		Effect.gen(function* () {
			if (opened.length === 0) return;

			const preset = yield* Effect.serviceOption(PrivacySettings);

			const presetEmergency = Option.isSome(preset)
				? preset.value.emergencyPurposes()
				: [];

			const presetRequire = Option.isSome(preset)
				? preset.value.accessRequire()
				: false;

			const presetReads = Option.isSome(preset)
				? preset.value.requiresAccessLog()
				: false;

			const emergency =
				reader !== undefined &&
				(givenEmergency.has(reader.purpose) ||
					presetEmergency.includes(reader.purpose));

			// A caller never weakens the preset: where it requires a declared
			// reader, `requireAccess: false` does not turn it off, and where
			// it records reads, `record: { queries: false }` does not stop a
			// query from being recorded. Emergency purposes are always
			// recorded, whatever `record` turns off.
			const recorded =
				recordedKind(kind, options.record) || (presetReads && kind === "query");

			if (!emergency && !recorded) return;

			const requireAccess = givenRequire === true || presetRequire;

			if (reader === undefined && requireAccess === true) {
				return yield* Effect.fail<AccessNotDeclared>(
					accessNotDeclared([...new Set(opened.map((each) => each.subject))]),
				);
			}

			const call = yield* AccessCall;
			const fresh = new Map<string, OpenedData>();

			for (const each of opened) {
				const key = accessKey(each.subject, each.what);

				if (call?.recorded.has(key) === true) continue;

				fresh.set(key, each);
			}

			if (fresh.size === 0) return;

			const at = DateTime.formatIso(
				DateTime.makeUnsafe(yield* Clock.currentTimeMillis),
			);

			yield* sink.append(
				[...fresh.values()].map((each): AccessRecord => ({
					id: randomUuid(),
					subject: each.subject,
					actor: reader?.actor ?? null,
					purpose: reader?.purpose ?? null,
					emergency,
					what: each.what,
					at,
					instance,
					kind,
				})),
			);

			// Remembered once written: a failed write records nothing, so the
			// next read tries again.
			for (const key of fresh.keys()) call?.recorded.add(key);
		});

	const log: AccessLog = {
		opened: (opened) =>
			Effect.gen(function* () {
				const scope = yield* ReadScope;
				const current = yield* CurrentReader;

				return yield* write(
					current?.reader,
					scope.kind,
					scope.what === undefined
						? opened
						: opened.map((each) => ({ ...each, what: scope.what! })),
				);
			}),
		record: (subject, what) =>
			Effect.gen(function* () {
				const current = yield* CurrentReader;

				return yield* write(current?.reader, "query", [{ subject, what }]);
			}),
		accesses: (filter) => {
			if (sink.read === undefined) {
				return Effect.fail(
					storageError(
						"This access sink cannot read its records back",
						undefined,
					),
				);
			}

			return sink.read({
				subject: filter.subject,
				actor: filter.actor,
				purposes:
					filter.purpose === undefined
						? undefined
						: typeof filter.purpose === "string"
							? [filter.purpose]
							: filter.purpose,
				fromMillis: millisOf(filter.from),
				toMillis: millisOf(filter.to),
				emergency: filter.emergency,
			});
		},
	};

	return log;
});

/** `makeAccessLog` as a layer, over the sink it is given. */
export const layerAccessLog = (
	options: AccessLogOptions = {},
): Layer.Layer<AccessLog, never, AccessSink> =>
	Layer.effect(AccessLog, makeAccessLog(options));

/** Whether a record passes a query: for sinks that filter in memory. */
export const matchesAccessQuery = (
	record: AccessRecord,
	query: AccessQuery,
): boolean => {
	const at = Date.parse(record.at);

	return (
		(query.subject === undefined || record.subject === query.subject) &&
		(query.actor === undefined || record.actor === query.actor) &&
		(query.purposes === undefined ||
			(record.purpose !== null && query.purposes.includes(record.purpose))) &&
		(query.fromMillis === undefined || at >= query.fromMillis) &&
		(query.toMillis === undefined || at < query.toMillis) &&
		(query.emergency === undefined || record.emergency === query.emergency)
	);
};

/** Records held in memory, for tests. */
export const layerMemoryAccessSink = (): Layer.Layer<AccessSink> =>
	Layer.effect(
		AccessSink,
		Effect.gen(function* () {
			const records = yield* SynchronizedRef.make<ReadonlyArray<AccessRecord>>(
				[],
			);

			return AccessSink.of({
				append: (added) =>
					SynchronizedRef.update(records, (all) => [...all, ...added]),
				read: (query) =>
					Effect.map(SynchronizedRef.get(records), (all) =>
						all.filter((record) => matchesAccessQuery(record, query)),
					),
			});
		}),
	);

/**
 * Puts the reader in the context of everything `effect` does, as one call:
 * a second read of the same subject in the same aggregate writes no second
 * record.
 */
export const withAccess = <A, E, R>(
	reader: Reader,
	effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
	Effect.suspend(() =>
		effect.pipe(
			Effect.provideService(CurrentReader, { reader: { ...reader } }),
			Effect.provideService(AccessCall, { recorded: new Set() }),
		),
	);

/** Reads the record back: the raw material of an accounting of disclosures. */
export const accesses = (
	filter: AccessFilter = {},
): Effect.Effect<ReadonlyArray<AccessRecord>, DataError, AccessLog> =>
	Effect.flatMap(AccessLog, (log) => log.accesses(filter));

/**
 * Records a read the framework cannot see — a query over a read model — for
 * the reader in context. Fails with `AccessNotDeclared` outside `withAccess`
 * when the access log requires a reader.
 */
export const recordAccess = (
	subject: string,
	options: { readonly what: AccessWhat },
): Effect.Effect<void, DataError, AccessLog> =>
	Effect.flatMap(AccessLog, (log) => log.record(subject, options.what));

/**
 * What a decode records with: the access log in context, else the one the
 * transform was built with. Undefined when there is neither.
 */
export const currentAccessLog = (
	built: AccessLog | undefined,
): Effect.Effect<AccessLog | undefined> =>
	Effect.map(Effect.serviceOption(AccessLog), (found) =>
		Option.getOrElse(found, () => built),
	);

/**
 * Runs a decode's effect synchronously, as a synchronous store needs, with
 * what the calling fiber holds about the read: its reader, its kind, its
 * call and its access log. A store reads inside an effect, so the fiber is
 * there; a read made outside any is made by no reader.
 */
export const provideCallerAccess = <A, E, R>(
	effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> => {
	const caller = Fiber.getCurrent();

	if (caller === undefined) return effect;

	const log = Context.getOption(caller.context, AccessLog);
	const preset = Context.getOption(caller.context, PrivacySettings);

	let scoped = effect.pipe(
		Effect.provideService(ReadScope, caller.getRef(ReadScope)),
		Effect.provideService(AccessCall, caller.getRef(AccessCall)),
		Effect.provideService(CurrentReader, caller.getRef(CurrentReader)),
		Effect.provideService(AllowRestricted, caller.getRef(AllowRestricted)),
	);

	if (Option.isSome(preset)) {
		scoped = scoped.pipe(Effect.provideService(PrivacySettings, preset.value));
	}

	return Option.isSome(log)
		? Effect.provideService(scoped, AccessLog, log.value)
		: scoped;
};
