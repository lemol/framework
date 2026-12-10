/**
 * A path taken through a model, written as the given/when/then spec that
 * states it: what a playground exports once a run has shown something worth
 * keeping. Text for `specify` from `@lemol/framework/testing`; no store.
 *
 * @module inspect/spec
 */

/** One decision: the history it was made over, the command, and what came of it. */
export interface SpecStep {
	readonly given: ReadonlyArray<unknown>;
	readonly when: unknown;
	readonly then:
		| { readonly events: ReadonlyArray<unknown> }
		| { readonly error: unknown };
}

const IDENTIFIER = /^[A-Za-z_$][\w$]*$/;

/** A value as TypeScript writes it: a `bigint` with its `n`, a `Date` rebuilt. */
export const toLiteral = (value: unknown, indent = ""): string => {
	if (typeof value === "bigint") return `${value}n`;

	if (value === undefined) return "undefined";

	if (value instanceof Date) {
		return `new Date(${JSON.stringify(value.toISOString())})`;
	}

	if (Array.isArray(value)) {
		if (value.length === 0) return "[]";

		const inner = `${indent}\t`;

		return `[\n${value.map((each) => `${inner}${toLiteral(each, inner)},`).join("\n")}\n${indent}]`;
	}

	if (typeof value === "object" && value !== null) {
		const entries = Object.entries(value).filter(
			([, each]) => each !== undefined,
		);

		if (entries.length === 0) return "{}";

		return `{ ${entries
			.map(
				([key, each]) =>
					`${IDENTIFIER.test(key) ? key : JSON.stringify(key)}: ${toLiteral(each, indent)}`,
			)
			.join(", ")} }`;
	}

	return JSON.stringify(value) ?? "undefined";
};

/**
 * The steps as calls on a spec named `subject`, in order. A step that stored
 * events ends in `thenEmits`, one the rules refused in `thenFails`.
 */
export const toSpecText = (
	steps: ReadonlyArray<SpecStep>,
	options: { readonly subject?: string | undefined } = {},
): string => {
	const subject = options.subject ?? "spec";

	return steps
		.map((step) =>
			[
				subject,
				`\t.given(${toLiteral(step.given, "\t")})`,
				`\t.when(${toLiteral(step.when, "\t")})`,
				"events" in step.then
					? `\t.thenEmits(${toLiteral(step.then.events, "\t")});`
					: `\t.thenFails(${toLiteral(step.then.error, "\t")});`,
			].join("\n"),
		)
		.join("\n\n");
};
