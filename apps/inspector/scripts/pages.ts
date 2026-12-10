import type { LoadedSystem } from "../app/data.ts";
import { to } from "../app/links.ts";

/**
 * Every page the bundles give rise to. The tests fetch each and the static
 * build writes each, so a page that exists is one both know about.
 */
export const pagesOf = (
	systems: ReadonlyArray<LoadedSystem>,
): ReadonlyArray<string> => [
	to.home(),
	...systems.flatMap((system) => [
		to.model(system.slug),
		to.lanes(system.slug),
		to.catalog(system.slug),
		to.privacy(system.slug),
		to.lifecycles(system.slug),
		...system.description.aggregates.map((aggregate) =>
			to.aggregate(system.slug, aggregate.type),
		),
		...system.recordings.flatMap((recording) => [
			to.log(system.slug, recording.slug),
			to.subjects(system.slug, recording.slug),
			to.integrity(system.slug, recording.slug),
			to.operations(system.slug, recording.slug),
			...recording.streams.map((stream) =>
				to.stream(system.slug, recording.slug, stream.type, stream.id),
			),
			...recording.subjects.map((subject) =>
				to.subject(system.slug, recording.slug, subject.id),
			),
			...[...new Set(recording.events.map((event) => event.correlationId))]
				.filter((id) => id !== "")
				.map((id) => to.conversation(system.slug, recording.slug, id)),
		]),
	]),
];
