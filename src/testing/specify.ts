import type { Decide, Evolve } from "@lemol/framework/core";
import { Equal, Formatter, Result } from "effect";

/**
 * What a spec needs of a model: where an aggregate starts, how an event moves
 * it, and how it answers a command. A repository's config already carries
 * `initial` and `evolve`, so `{ ...config, decide }` is one.
 */
export interface SpecifiableModel<Id, State, Command, Event, Error> {
	readonly initial: (id: Id) => State;
	readonly evolve: Evolve<State, Event>;
	readonly decide: Decide<State, Command, Event, Error>;
}

/** One `given(...).when(...)` as a spec ran it: what `decide` was asked and answered. */
export interface SpecObservation<Id, Command, Event, Error> {
	readonly id: Id | undefined;
	readonly given: ReadonlyArray<Event>;
	readonly command: Command;
	readonly outcome: Result.Result<ReadonlyArray<Event>, Error>;
}

export interface SpecifyOptions<Id, Command, Event, Error> {
	/**
	 * Told every decision the specs ask for, before it is held to what the
	 * spec states: `specEvidence(...).observe` in `inspect` collects them, so
	 * a model's specs double as its documentation.
	 */
	readonly observe?:
		| ((observation: SpecObservation<Id, Command, Event, Error>) => void)
		| undefined;
}

export interface Specification<Command, Event, Error> {
	/** The aggregate's history: folded with `evolve` from its initial state. */
	readonly given: (
		events: ReadonlyArray<Event>,
	) => GivenSpecification<Command, Event, Error>;
}

export interface GivenSpecification<Command, Event, Error> {
	readonly when: (command: Command) => WhenSpecification<Event, Error>;
}

export interface WhenSpecification<Event, Error> {
	/**
	 * Throws a `SpecificationError` unless `decide` produced these events. Not
	 * `then`: that would make a spec a thenable, which `await` would call.
	 */
	readonly thenEmits: (events: ReadonlyArray<Event>) => void;
	/** Throws a `SpecificationError` unless `decide` refused with this error. */
	readonly thenFails: (error: Error) => void;
}

/**
 * A spec that did not hold. The message shows expected against actual;
 * `expected` and `actual` keep the values for a runner that diffs them.
 */
export class SpecificationError extends Error {
	override readonly name = "SpecificationError";
	readonly expected: unknown;
	readonly actual: unknown;

	constructor(message: string, expected: unknown, actual: unknown) {
		super(message);
		this.expected = expected;
		this.actual = actual;
	}
}

const show = (value: unknown) => Formatter.format(value);

const count = (n: number) => (n === 1 ? "1 event" : `${n} events`);

const nameOf = (command: unknown) => {
	const tag = (command as { readonly _tag?: unknown } | null)?._tag;

	return typeof tag === "string" ? tag : "the command";
};

/** One event a line; `>` marks those the other side does not have. */
const listEvents = (
	label: string,
	events: ReadonlyArray<unknown>,
	other?: ReadonlyArray<unknown>,
) => [
	`  ${label} ${count(events.length)}:`,
	...events.map((event, i) => {
		const differs = other !== undefined && !Equal.equals(event, other[i]);

		return `  ${differs ? ">" : " "} ${i} ${show(event)}`;
	}),
];

/**
 * A given/when/then harness for a model's rules. It folds `given` with
 * `evolve`, calls `decide`, and throws a `SpecificationError` when the
 * outcome is not the one stated. It needs no store and no test runner: any
 * runner reports a thrown error.
 *
 * The aggregate id is what `initial` is called with; leave it out when
 * `initial` takes none.
 */
export function specify<State, Command, Event, Error>(
	model: SpecifiableModel<void, State, Command, Event, Error>,
	id?: undefined,
	options?: SpecifyOptions<void, Command, Event, Error>,
): Specification<Command, Event, Error>;
export function specify<Id, State, Command, Event, Error>(
	model: SpecifiableModel<Id, State, Command, Event, Error>,
	id: Id,
	options?: SpecifyOptions<Id, Command, Event, Error>,
): Specification<Command, Event, Error>;
export function specify<Id, State, Command, Event, Error>(
	model: SpecifiableModel<Id, State, Command, Event, Error>,
	id?: Id,
	options?: SpecifyOptions<Id, Command, Event, Error>,
): Specification<Command, Event, Error> {
	return {
		given: (given) => ({
			when: (command) => {
				const state = given.reduce(model.evolve, model.initial(id as Id));
				const outcome = model.decide(state, command);

				options?.observe?.({ id, given, command, outcome });

				const context = `Given ${given.length === 0 ? "no events" : count(given.length)}, when ${nameOf(command)}, decide`;

				return {
					thenEmits: (expected) => {
						if (Result.isFailure(outcome)) {
							throw new SpecificationError(
								[
									`${context} refused where events were expected.`,
									...listEvents("Expected", expected),
									`  Refused with: ${show(outcome.failure)}`,
								].join("\n"),
								expected,
								outcome.failure,
							);
						}

						const actual = outcome.success;

						if (Equal.equals(expected, actual)) return;

						throw new SpecificationError(
							[
								`${context} produced other events than expected.`,
								...listEvents("Expected", expected, actual),
								...listEvents("Actual", actual, expected),
							].join("\n"),
							expected,
							actual,
						);
					},
					thenFails: (expected) => {
						if (Result.isSuccess(outcome)) {
							throw new SpecificationError(
								[
									`${context} accepted where a refusal was expected.`,
									`  Expected refusal: ${show(expected)}`,
									...listEvents("Actual", outcome.success),
								].join("\n"),
								expected,
								outcome.success,
							);
						}

						if (Equal.equals(expected, outcome.failure)) return;

						throw new SpecificationError(
							[
								`${context} refused with another error than expected.`,
								`  Expected refusal: ${show(expected)}`,
								`  Actual refusal:   ${show(outcome.failure)}`,
							].join("\n"),
							expected,
							outcome.failure,
						);
					},
				};
			},
		}),
	};
}
