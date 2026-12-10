/**
 * What the examples share to show themselves: each describes its own system,
 * records its own run, and checks both. With `INSPECT_OUT` set to a
 * directory, the bundle is written there for the inspector to open:
 *
 *   INSPECT_OUT=apps/inspector/data bun examples/sqlite-monolith/main.ts
 */
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import {
	type Bundle,
	type Recording,
	type SystemDescription,
	decodeBundle,
} from "@lemol/framework/inspect";

/** Checks that a bundle is what the contract says, and writes it when asked to. */
export const publishBundle = (
	name: string,
	description: SystemDescription,
	recordings: ReadonlyArray<Recording>,
): Bundle => {
	const bundle = decodeBundle(
		JSON.parse(JSON.stringify({ description, recordings })),
	);

	const out = process.env.INSPECT_OUT;

	if (out !== undefined && out !== "") {
		mkdirSync(out, { recursive: true });
		writeFileSync(
			join(out, `${name}.json`),
			JSON.stringify(bundle, null, "\t"),
		);
	}

	return bundle;
};

/**
 * Fails the example when its description does not hold what it declares:
 * the aggregates it stores and how many fields it declared personal.
 */
export const expectDescribed = (
	description: SystemDescription,
	expected: {
		readonly aggregates: ReadonlyArray<string>;
		readonly personal: number;
	},
): void => {
	const found = description.aggregates
		.map((each) => each.type)
		.toSorted()
		.join();

	if (
		found !== expected.aggregates.toSorted().join() ||
		description.personalData.length !== expected.personal
	) {
		throw new Error(
			`The description of ${description.name} holds ${found || "no aggregate"} and ${description.personalData.length} personal fields, not ${expected.aggregates.join()} and ${expected.personal}`,
		);
	}
};

/** Fails the example when its recording holds a value it declared personal. */
export const expectMasked = (
	recording: Recording,
	values: ReadonlyArray<string>,
): void => {
	const text = JSON.stringify(recording);

	for (const value of values) {
		if (text.includes(value)) {
			throw new Error(
				`The masked recording of ${recording.system} holds a declared value`,
			);
		}
	}
};
