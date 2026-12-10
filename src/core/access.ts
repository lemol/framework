import { Context, Effect } from "effect";

/**
 * What every store needs to know about a read of protected data, so the
 * privacy module can record it: who asks for the read (`ReadScope`), and which
 * call it belongs to (`AccessCall`). Core knows no access log; it only carries
 * these for whoever opens a declared field.
 *
 * @module core/access
 */

/**
 * Who a read is made for. A query is the application reading on someone's
 * behalf and is recorded; a dispatch, a projector and a process manager are
 * the system, and are recorded only when the access log is told to.
 */
export type ReadKind = "query" | "dispatch" | "projector" | "process-manager";

/** What a read opened: an aggregate's stream, one subject's export, or a read model. */
export type AccessWhat =
	| { readonly aggregate: readonly [string, string] }
	| { readonly export: string }
	| { readonly readModel: string };

export interface ReadScopeValue {
	readonly kind: ReadKind;
	/** Names the read for every aggregate it opens: an export does. */
	readonly what?: AccessWhat | undefined;
}

/** The kind of read the current fiber makes; a query unless something said. */
export const ReadScope = Context.Reference<ReadScopeValue>(
	"@lemol/framework/core/ReadScope",
	{ defaultValue: () => ({ kind: "query" }) },
);

/**
 * Marks every read `effect` makes as `kind`. A read already marked as
 * something other than a query keeps its mark: a projection run inline by a
 * dispatch is part of the dispatch.
 */
export const readingAs =
	(kind: ReadKind) =>
	<A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
		Effect.flatMap(ReadScope, (scope) =>
			scope.kind !== "query"
				? effect
				: Effect.provideService(effect, ReadScope, { ...scope, kind }),
		);

/** Names every aggregate `effect` opens as `what`: one subject's export. */
export const readingFor =
	(what: AccessWhat) =>
	<A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
		Effect.flatMap(ReadScope, (scope) =>
			Effect.provideService(effect, ReadScope, { ...scope, what }),
		);

/** What one call has recorded already, by subject and what was read. */
export interface AccessCallValue {
	readonly recorded: Set<string>;
}

/**
 * The call a read belongs to: one record per subject and per call, not per
 * field or per page. Absent, each decode is a call of its own.
 */
export const AccessCall = Context.Reference<AccessCallValue | undefined>(
	"@lemol/framework/core/AccessCall",
	{ defaultValue: () => undefined },
);

/** Runs `effect` as one call, unless it already runs inside one. */
export const oneAccessCall = <A, E, R>(
	effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
	Effect.flatMap(AccessCall, (call) =>
		call !== undefined
			? effect
			: Effect.suspend(() =>
					Effect.provideService(effect, AccessCall, { recorded: new Set() }),
				),
	);

/** The key a call remembers a record under. */
export const accessKey = (subject: string, what: AccessWhat): string =>
	JSON.stringify([subject, what]);

/**
 * A declared field was opened outside `withAccess` where the access log
 * requires a reader: nothing was handed back.
 */
export interface AccessNotDeclared {
	readonly _tag: "AccessNotDeclared";
	readonly message: string;
	/** The subjects whose data the read would have opened. */
	readonly subjects: ReadonlyArray<string>;
}

export const accessNotDeclared = (
	subjects: ReadonlyArray<string>,
): AccessNotDeclared => ({
	_tag: "AccessNotDeclared",
	message: `A read of protected data of ${subjects.join(", ")} was made outside withAccess, and the access log requires a reader`,
	subjects,
});

export const isAccessNotDeclared = (
	error: unknown,
): error is AccessNotDeclared =>
	(error as { readonly _tag?: unknown } | null)?._tag === "AccessNotDeclared";
