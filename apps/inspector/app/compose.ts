import { type Bundle, decodeBundle } from "./inspect.ts";

/** A JSON document as it was handed over, with the name it came under. */
export interface Handed {
	readonly name: string;
	readonly value: unknown;
}

const isRecord = (value: unknown): value is Record<string, unknown> =>
	typeof value === "object" && value !== null && !Array.isArray(value);

/**
 * Bundles from whatever an export wrote: a bundle as it is, or a description
 * and the recordings of the system it names, in any order. A recording whose
 * system nothing here describes is refused, with the name of the file.
 */
export const composeBundles = (
	documents: ReadonlyArray<Handed>,
): ReadonlyArray<Bundle> => {
	const described = new Map<string, { description: unknown; from: string }>();
	const recorded = new Map<string, Array<unknown>>();

	const record = (system: string, recording: unknown) => {
		recorded.set(system, [...(recorded.get(system) ?? []), recording]);
	};

	const strays: Array<{ from: string; system: string }> = [];

	for (const { name, value } of documents) {
		if (!isRecord(value)) {
			throw new Error(`${name} is not a JSON object.`);
		}

		if (isRecord(value.description) && Array.isArray(value.recordings)) {
			const system = String(value.description.name);

			described.set(system, { description: value.description, from: name });

			for (const recording of value.recordings) record(system, recording);
		} else if (
			Array.isArray(value.entries) &&
			typeof value.system === "string"
		) {
			strays.push({ from: name, system: value.system });
			record(value.system, value);
		} else if (
			typeof value.name === "string" &&
			Array.isArray(value.aggregates)
		) {
			described.set(value.name, { description: value, from: name });
		} else {
			throw new Error(
				`${name} is neither a bundle, a description nor a recording.`,
			);
		}
	}

	for (const stray of strays) {
		if (!described.has(stray.system)) {
			throw new Error(
				`${stray.from} records ${stray.system}, which nothing given here describes.`,
			);
		}
	}

	return [...described].map(([system, { description, from }]) => {
		try {
			return decodeBundle({
				description,
				recordings: recorded.get(system) ?? [],
			});
		} catch (error) {
			throw new Error(
				`${from} does not hold what an export writes: ${String(error).split("\n")[0]}`,
				{ cause: error },
			);
		}
	});
};
