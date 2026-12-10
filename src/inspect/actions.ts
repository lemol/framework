import { Effect, Result, Schema } from "effect";
import { FieldDescription } from "./contract";
import { fieldsOf, membersOf } from "./fields";

/**
 * What a running system lets an inspector do to it, beside reading it. An
 * action is a name and an effect the application wrote: a dispatch goes
 * through the application's bus, an erasure through its erasure service.
 * The inspector is given no way of its own into the store.
 *
 * @module inspect/actions
 */

/** One form an action's input takes: a tagged member of a union, or the whole of it. */
export const ActionForm = Schema.Struct({
	/** The `_tag` the form's input carries, when the input is a tagged union. */
	type: Schema.optionalKey(Schema.String),
	fields: Schema.Array(FieldDescription),
});
export type ActionForm = typeof ActionForm.Type;

/** An action as a caller sees it: what it is called and what it asks for. */
export const ActionDescription = Schema.Struct({
	name: Schema.String,
	label: Schema.String,
	about: Schema.optionalKey(Schema.String),
	/** False for one that stores nothing: a verification, a reading. */
	changes: Schema.Boolean,
	/** Whether it can be asked what it would do, without doing it. */
	dryRun: Schema.Boolean,
	forms: Schema.Array(ActionForm),
});
export type ActionDescription = typeof ActionDescription.Type;

/** What came of asking for an action. A refusal is an answer, not a fault. */
export const ActionOutcome = Schema.Union([
	Schema.Struct({
		status: Schema.Literal("done"),
		dryRun: Schema.Boolean,
		result: Schema.Json,
	}),
	Schema.Struct({
		status: Schema.Literal("refused"),
		dryRun: Schema.Boolean,
		/** The failure's `_tag`, as the application named it. */
		error: Schema.String,
		message: Schema.optionalKey(Schema.String),
	}),
	Schema.Struct({
		status: Schema.Literal("invalid"),
		message: Schema.String,
	}),
]);
export type ActionOutcome = typeof ActionOutcome.Type;

export const decodeActions = Schema.decodeUnknownSync(
	Schema.Struct({ actions: Schema.Array(ActionDescription) }),
);

export const decodeActionOutcome = Schema.decodeUnknownSync(ActionOutcome);

/** An action as the handler holds it. Built with `defineAction`. */
export interface InspectAction<R = never> {
	readonly label: string;
	readonly about?: string | undefined;
	readonly changes: boolean;
	/** The input's schema; none for an action that asks for nothing. */
	readonly input?: Schema.Top | undefined;
	readonly run: (input: unknown) => Effect.Effect<unknown, unknown, R>;
	readonly dryRun?:
		| ((input: unknown) => Effect.Effect<unknown, unknown, R>)
		| undefined;
}

/**
 * An action over an input the schema describes. The input arrives as JSON
 * and is decoded before `run` sees it; what `run` fails with is told as a
 * refusal by its `_tag`, and what it succeeds with is the result.
 */
export const defineAction = <
	S extends Schema.Top,
	R = never,
	R2 = never,
>(action: {
	readonly label: string;
	readonly about?: string | undefined;
	/** False for one that stores nothing; true when not said. */
	readonly changes?: boolean | undefined;
	readonly input: S;
	readonly run: (input: S["Type"]) => Effect.Effect<unknown, unknown, R>;
	/** What it would do, storing nothing. */
	readonly dryRun?:
		| ((input: S["Type"]) => Effect.Effect<unknown, unknown, R2>)
		| undefined;
}): InspectAction<R | R2> => ({
	label: action.label,
	about: action.about,
	changes: action.changes ?? true,
	input: action.input,
	run: action.run as InspectAction<R | R2>["run"],
	dryRun: action.dryRun as InspectAction<R | R2>["dryRun"],
});

/** An action that asks for nothing: a button. */
export const defineSimpleAction = <R = never>(action: {
	readonly label: string;
	readonly about?: string | undefined;
	readonly changes?: boolean | undefined;
	readonly run: Effect.Effect<unknown, unknown, R>;
	/** What it would do, with nothing changed. */
	readonly dryRun?: Effect.Effect<unknown, unknown, R> | undefined;
}): InspectAction<R> => {
	const dryRun = action.dryRun;

	return {
		label: action.label,
		about: action.about,
		changes: action.changes ?? true,
		run: () => action.run,
		...(dryRun === undefined ? {} : { dryRun: () => dryRun }),
	};
};

/**
 * Dispatching a command, through whatever the application dispatches with.
 * With `tryCommand`, the same command can be asked what it would decide:
 * the events it would store or the refusal, with nothing stored.
 */
export const dispatchAction = <
	S extends Schema.Top,
	R = never,
	R2 = never,
>(options: {
	readonly commands: S;
	readonly dispatch: (command: S["Type"]) => Effect.Effect<unknown, unknown, R>;
	readonly tryCommand?:
		| ((command: S["Type"]) => Effect.Effect<unknown, unknown, R2>)
		| undefined;
}): InspectAction<R | R2> =>
	defineAction({
		label: "Dispatch a command",
		about:
			"Through the application's own bus: the same rules, the same transaction, the same listeners.",
		input: options.commands,
		run: (command) =>
			options.dispatch(command).pipe(Effect.as({ accepted: true })),
		dryRun: options.tryCommand,
	});

const forms = (input: Schema.Top | undefined): ReadonlyArray<ActionForm> => {
	if (input === undefined) return [{ fields: [] }];

	const members = membersOf(input);

	return members.length === 0
		? [{ fields: fieldsOf(input.ast) }]
		: members.map((member) => ({
				type: member.type,
				fields: fieldsOf(member.ast),
			}));
};

/** The actions as a caller is told of them. */
export const describeActions = <R>(
	actions: Readonly<Record<string, InspectAction<R>>>,
): ReadonlyArray<ActionDescription> =>
	Object.entries(actions).map(([name, action]) => ({
		name,
		label: action.label,
		...(action.about === undefined ? {} : { about: action.about }),
		changes: action.changes,
		dryRun: action.dryRun !== undefined,
		forms: forms(action.input),
	}));

/** Whatever an action answered, as JSON: a `bigint` as its digits. */
const asJson = (value: unknown): Schema.Json =>
	JSON.parse(
		JSON.stringify(value ?? null, (_, each: unknown) =>
			typeof each === "bigint" ? each.toString() : each,
		),
	) as Schema.Json;

const tagOf = (failure: unknown): string =>
	typeof failure === "object" &&
	failure !== null &&
	"_tag" in failure &&
	typeof failure._tag === "string"
		? failure._tag
		: "Failed";

const messageOf = (failure: unknown): string | undefined =>
	typeof failure === "object" &&
	failure !== null &&
	"message" in failure &&
	typeof failure.message === "string" &&
	failure.message !== ""
		? failure.message
		: undefined;

/**
 * Runs one action for a request. It never fails: an input the schema does
 * not accept is `invalid`, a failure of the effect is `refused`. A defect is
 * still a defect, for whoever runs this to answer for.
 */
export const runAction = <R>(
	action: InspectAction<R>,
	request: { readonly input?: unknown; readonly dryRun?: boolean | undefined },
): Effect.Effect<ActionOutcome, never, R> =>
	Effect.gen(function* () {
		const dryRun = request.dryRun === true;
		const effect = dryRun ? action.dryRun : action.run;

		if (effect === undefined) {
			return {
				status: "invalid",
				message: "This action cannot be asked what it would do",
			} as const;
		}

		let input: unknown;

		if (action.input !== undefined) {
			const decoded = yield* Effect.result(
				Schema.decodeUnknownEffect(
					Schema.toCodecJson(action.input) as unknown as Schema.Codec<
						unknown,
						unknown
					>,
				)(request.input),
			);

			if (Result.isFailure(decoded)) {
				return {
					status: "invalid",
					message: String(decoded.failure.message),
				} as const;
			}

			input = decoded.success;
		}

		const answered = yield* Effect.result(effect(input));

		if (Result.isFailure(answered)) {
			const message = messageOf(answered.failure);

			return {
				status: "refused",
				dryRun,
				error: tagOf(answered.failure),
				...(message === undefined ? {} : { message }),
			} as const;
		}

		return {
			status: "done",
			dryRun,
			result: asJson(answered.success),
		} as const;
	});
