import type { Decide, Evolve } from "@lemol/framework/core";
import { Predicate, Result } from "effect";
import type { Decision } from "./contract";

/**
 * What the views over one aggregate type need of its model. A repository's
 * config carries `initial` and `evolve`; `decide` and `phase` are added.
 */
export interface InspectedModel<
	State = any,
	Command = any,
	Event = any,
	Error = any,
> {
	readonly initial: (id: any) => State;
	readonly evolve: Evolve<State, Event>;
	readonly decide?: Decide<State, Command, Event, Error> | undefined;
	/**
	 * Names the phase a state is in: `"open"`, `"closed"`. A domain's state is
	 * data, so the phase is the abstraction its diagrams are drawn in; without
	 * it they fall back to the last event's type.
	 */
	readonly phase?: ((state: State) => string) | undefined;
	/** The phases in the order to list them; others follow as they are seen. */
	readonly phases?: ReadonlyArray<string> | undefined;
}

/** A tagged value's tag, or `fallback` when it has none. */
export const tagOf = (value: unknown, fallback: string): string =>
	Predicate.isObject(value) && Predicate.isString(value._tag)
		? value._tag
		: fallback;

const phaseOf = (model: InspectedModel, state: unknown): string | undefined => {
	if (model.phase === undefined) return undefined;

	try {
		return model.phase(state);
	} catch {
		return undefined;
	}
};

/** What a decision came from: a history, a command, and the answer. */
export interface Observation {
	readonly id?: unknown;
	readonly given: ReadonlyArray<unknown>;
	readonly command: unknown;
	readonly outcome: Result.Result<ReadonlyArray<unknown>, unknown>;
}

/** One observation as a decision, with the phases the model names. */
export const decisionOf = (
	aggregate: string,
	model: InspectedModel,
	observation: Observation,
	evidence: Decision["evidence"],
): Decision => {
	const before = observation.given.reduce(
		model.evolve,
		model.initial(observation.id),
	);

	const phase = phaseOf(model, before);
	const last = observation.given.at(-1);

	const base = {
		aggregate,
		command: tagOf(observation.command, "command"),
		...(phase !== undefined ? { phase } : {}),
		...(last !== undefined ? { after: tagOf(last, "event") } : {}),
		evidence,
		count: 1,
	};

	if (Result.isFailure(observation.outcome)) {
		return {
			...base,
			outcome: {
				kind: "refused",
				error: tagOf(observation.outcome.failure, "refused"),
			},
		};
	}

	const events = observation.outcome.success;
	const after = phaseOf(model, events.reduce(model.evolve, before));

	return {
		...base,
		outcome: {
			kind: "events",
			events: events.map((event) => tagOf(event, "event")),
			...(after !== undefined ? { phase: after } : {}),
		},
	};
};

const keyOf = (decision: Decision): string =>
	JSON.stringify([
		decision.aggregate,
		decision.command,
		decision.phase ?? null,
		decision.phase === undefined ? (decision.after ?? null) : null,
		decision.outcome,
		decision.evidence,
	]);

/** The same decision seen twice is one row with a count of two. */
export const mergeDecisions = (
	decisions: Iterable<Decision>,
): ReadonlyArray<Decision> => {
	const merged = new Map<string, Decision>();

	for (const decision of decisions) {
		const key = keyOf(decision);
		const seen = merged.get(key);

		merged.set(
			key,
			seen === undefined
				? decision
				: { ...seen, count: seen.count + decision.count },
		);
	}

	return [...merged.values()];
};

/** Collects the decisions a model's specs state, for `describeSystem`. */
export interface SpecEvidence {
	/**
	 * What `specify` takes as its `observe` option: called once per
	 * `given(...).when(...)`, whether the spec then holds or not.
	 */
	readonly observe: (observation: Observation) => void;
	readonly decisions: () => ReadonlyArray<Decision>;
}

/**
 * Evidence from specs: each given/when/then a model's specs run is one
 * observed decision, so a description can show what a command does in each
 * phase with no store and no recording.
 */
export const specEvidence = (
	aggregate: string,
	model: InspectedModel,
): SpecEvidence => {
	const seen: Array<Decision> = [];

	return {
		observe: (observation) => {
			seen.push(decisionOf(aggregate, model, observation, "spec"));
		},
		decisions: () => mergeDecisions(seen),
	};
};

/**
 * A bounded walk of `decide` from the model's initial state: every sample
 * command is tried in every state reached, to `depth` steps. States are told
 * apart by their phase when the model names one, so the walk ends; without a
 * phase it is told apart by its JSON.
 */
export const exploreDecisions = (
	aggregate: string,
	model: InspectedModel,
	options: {
		readonly id?: unknown;
		readonly commands: ReadonlyArray<unknown>;
		readonly depth?: number | undefined;
		readonly limit?: number | undefined;
	},
): ReadonlyArray<Decision> => {
	const decide = model.decide;

	if (decide === undefined) return [];

	const depth = options.depth ?? 4;
	const limit = options.limit ?? 200;
	const found: Array<Decision> = [];
	const visited = new Set<string>();

	const identify = (state: unknown): string =>
		phaseOf(model, state) ??
		JSON.stringify(state, (_key, value: unknown) =>
			typeof value === "bigint" ? `${value}n` : value,
		);

	let frontier: ReadonlyArray<ReadonlyArray<unknown>> = [[]];

	for (let step = 0; step < depth && frontier.length > 0; step++) {
		const next: Array<ReadonlyArray<unknown>> = [];

		for (const given of frontier) {
			const state = given.reduce(model.evolve, model.initial(options.id));
			const identity = identify(state);

			if (visited.has(identity)) continue;

			visited.add(identity);

			for (const command of options.commands) {
				if (found.length >= limit) return mergeDecisions(found);

				const outcome = decide(state, command);

				found.push(
					decisionOf(
						aggregate,
						model,
						{ id: options.id, given, command, outcome },
						"explored",
					),
				);

				if (Result.isSuccess(outcome) && outcome.success.length > 0) {
					next.push([...given, ...outcome.success]);
				}
			}
		}

		frontier = next;
	}

	return mergeDecisions(found);
};
