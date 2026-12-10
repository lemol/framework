import { type StoredEvent, eventMetadata } from "@lemol/framework/core";

/** Something `@` something: the shape of an email address. */
const EMAIL = /[^\s@]+@[^\s@]+/;

/**
 * Digits with what a phone number is written with — a leading `+`, spaces,
 * dots, dashes and brackets — and 7 to 15 digits, as E.164 allows.
 */
const PHONE = /^\+?[\d\s().-]+$/;

const shapeOf = (
	id: string,
): "an email address" | "a phone number" | undefined => {
	if (EMAIL.test(id)) return "an email address";

	const digits = id.replaceAll(/\D/g, "").length;

	if (PHONE.test(id) && digits >= 7 && digits <= 15) return "a phone number";

	return undefined;
};

/**
 * Throws naming every aggregate id, `actor` and `onBehalfOf` among these
 * events that is shaped like an email address or a phone number.
 *
 * An id and the metadata are stored in the clear for good: no key covers
 * them, `forget` leaves them, and they are in every index and span. So they
 * are generated ids. A natural key that has to stay findable goes in a tag
 * as a pseudonym instead (`Pseudonyms`, `personalTag`). A purely numeric id
 * of 7 digits or more reads as a phone number here: give it a prefix.
 *
 * Read a source's events from its store, or make them with `storedEvents`,
 * and assert in a test.
 */
export function assertOpaqueIds(events: Iterable<StoredEvent>): void {
	const found = new Set<string>();

	for (const event of events) {
		const metadata = eventMetadata(event);

		const named: ReadonlyArray<readonly [string, string | null | undefined]> = [
			["id", event.aggregateId],
			["actor", metadata.actor],
			["onBehalfOf", metadata.context.onBehalfOf],
		];

		for (const [what, id] of named) {
			if (id === null || id === undefined) continue;

			const shape = shapeOf(id);

			if (shape === undefined) continue;

			found.add(
				what === "id"
					? `${event.aggregateType} ${id}: its id looks like ${shape}`
					: `${event.aggregateType} ${event.aggregateId}: ${what} ${id} looks like ${shape}`,
			);
		}
	}

	if (found.size === 0) return;

	throw new Error(
		`Ids are stored in the clear for good, so they must be opaque:\n${[...found].map((line) => `- ${line}`).join("\n")}`,
	);
}
