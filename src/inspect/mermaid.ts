import type {
	AggregateDescription,
	Decision,
	Lifecycle,
	RecordedEvent,
	Recording,
	SystemDescription,
} from "./contract";
import { mergeDecisions } from "./decisions";

/** Which picture of a description to write as Mermaid text. */
export type MermaidView =
	| { readonly view: "model" }
	| { readonly view: "aggregate"; readonly aggregate: string }
	| { readonly view: "lifecycle"; readonly lifecycle: string }
	| { readonly view: "privacy" };

export interface MermaidOptions {
	/**
	 * Decisions seen beside the ones the description carries: a recording's,
	 * so the edges it adds are drawn with their evidence.
	 */
	readonly decisions?: ReadonlyArray<Decision> | undefined;
}

/** The ids the text gives its nodes, so a viewer can find them in the picture. */
/** A projection's name, with its version once it has moved past the first. */
export const projectionLabel = (projection: {
	readonly name: string;
	readonly version: number;
}): string =>
	projection.version > 1
		? `${projection.name} v${projection.version}`
		: projection.name;

export const nodeIds = {
	command: (type: string): string => `c_${safe(type)}`,
	aggregate: (type: string): string => `a_${safe(type)}`,
	event: (aggregate: string, type: string): string =>
		`e_${safe(aggregate)}_${safe(type)}`,
	/** A projection's versions are told apart: both may stand in one system. */
	projection: (name: string, version = 1): string =>
		version > 1 ? `p_${safe(name)}_v${version}` : `p_${safe(name)}`,
	process: (name: string): string => `m_${safe(name)}`,
	phase: (phase: string): string => `s_${safe(phase)}`,
	field: (source: string, event: string, path: string): string =>
		`f_${safe(source)}_${safe(event)}_${safe(path)}`,
} as const;

function safe(text: string): string {
	return text.replace(/[^A-Za-z0-9]/g, "_");
}

const quoted = (text: string): string => `"${text.replace(/"/g, "#quot;")}"`;

/** A label a sequence diagram reads as one: nothing its grammar splits on. */
const text = (value: string): string => value.replace(/[:;#\n]+/g, " ").trim();

const evidenceLabel = (decisions: ReadonlyArray<Decision>): string => {
	const count = (evidence: Decision["evidence"]): number =>
		decisions
			.filter((decision) => decision.evidence === evidence)
			.reduce((total, decision) => total + decision.count, 0);

	const parts = [
		count("recording") > 0 ? `seen ×${count("recording")}` : "",
		count("spec") > 0 ? `spec ×${count("spec")}` : "",
		count("recording") === 0 && count("spec") === 0 && count("explored") > 0
			? "explored"
			: "",
	];

	return parts.filter((part) => part !== "").join(", ");
};

const categoriesOf = (
	aggregate: AggregateDescription,
	event: string,
): ReadonlyArray<string> => [
	...new Set(
		aggregate.events
			.find((each) => each.type === event)
			?.fields.flatMap((field) =>
				field.personal === undefined ? [] : [field.personal.category],
			) ?? [],
	),
];

const allDecisions = (
	description: SystemDescription,
	options: MermaidOptions | undefined,
): ReadonlyArray<Decision> =>
	mergeDecisions([...description.decisions, ...(options?.decisions ?? [])]);

const modelText = (
	description: SystemDescription,
	decisions: ReadonlyArray<Decision>,
): string => {
	const lines: Array<string> = ["flowchart LR"];
	const personal: Array<string> = [];

	if (description.commands.length > 0) {
		lines.push(`  subgraph commands[${quoted("Commands")}]`);

		for (const command of description.commands) {
			lines.push(
				`    ${nodeIds.command(command.type)}([${quoted(command.type)}])`,
			);
		}

		lines.push("  end");
	}

	for (const aggregate of description.aggregates) {
		lines.push(
			`  subgraph ${nodeIds.aggregate(aggregate.type)}[${quoted(aggregate.type)}]`,
		);

		for (const event of aggregate.events) {
			const id = nodeIds.event(aggregate.type, event.type);
			const categories = categoriesOf(aggregate, event.type);

			if (categories.length > 0) personal.push(id);

			lines.push(
				`    ${id}[${quoted(
					categories.length > 0
						? `${event.type}<br><i>${categories.join(", ")}</i>`
						: event.type,
				)}]`,
			);
		}

		lines.push("  end");
	}

	if (description.projections.length > 0) {
		lines.push(`  subgraph readmodels[${quoted("Read models")}]`);

		for (const projection of description.projections) {
			lines.push(
				`    ${nodeIds.projection(projection.name, projection.version)}[(${quoted(projectionLabel(projection))})]`,
			);
		}

		lines.push("  end");
	}

	if (description.processes.length > 0) {
		lines.push(`  subgraph processes[${quoted("Processes")}]`);

		for (const process of description.processes) {
			lines.push(
				`    ${nodeIds.process(process.name)}{{${quoted(process.name)}}}`,
			);
		}

		lines.push("  end");
	}

	const known = new Set(
		description.aggregates.flatMap((aggregate) =>
			aggregate.events.map((event) => `${aggregate.type}\u0000${event.type}`),
		),
	);

	for (const command of description.commands) {
		const mine = decisions.filter(
			(decision) =>
				decision.command === command.type && decision.outcome.kind === "events",
		);

		const targets = new Map<string, Array<Decision>>();

		for (const decision of mine) {
			if (decision.outcome.kind !== "events") continue;

			for (const event of decision.outcome.events) {
				if (!known.has(`${decision.aggregate}\u0000${event}`)) continue;

				const id = nodeIds.event(decision.aggregate, event);

				targets.set(id, [...(targets.get(id) ?? []), decision]);
			}
		}

		if (targets.size === 0) {
			if (command.aggregate !== undefined) {
				lines.push(
					`  ${nodeIds.command(command.type)} --> ${nodeIds.aggregate(command.aggregate)}`,
				);
			}

			continue;
		}

		for (const [id, seen] of targets) {
			lines.push(
				`  ${nodeIds.command(command.type)} -- ${quoted(evidenceLabel(seen))} --> ${id}`,
			);
		}
	}

	for (const projection of description.projections) {
		for (const read of projection.reads) {
			for (const event of read.events) {
				if (!known.has(`${read.aggregate}\u0000${event}`)) continue;

				lines.push(
					`  ${nodeIds.event(read.aggregate, event)} --> ${nodeIds.projection(projection.name, projection.version)}`,
				);
			}
		}
	}

	const commands = new Set(description.commands.map((command) => command.type));

	for (const process of description.processes) {
		for (const read of process.reads) {
			for (const event of read.events) {
				if (!known.has(`${read.aggregate}\u0000${event}`)) continue;

				lines.push(
					`  ${nodeIds.event(read.aggregate, event)} --> ${nodeIds.process(process.name)}`,
				);
			}
		}

		for (const command of process.issues) {
			if (!commands.has(command)) continue;

			lines.push(
				`  ${nodeIds.process(process.name)} -. issues .-> ${nodeIds.command(command)}`,
			);
		}
	}

	if (personal.length > 0) {
		lines.push(`  class ${personal.join(",")} personal`);
	}

	return lines.join("\n");
};

const stateLines = (
	states: ReadonlyArray<{ readonly id: string; readonly label: string }>,
): ReadonlyArray<string> =>
	states.map(
		(state) => `  state ${quoted(state.label)} as ${nodeIds.phase(state.id)}`,
	);

const aggregateText = (
	description: SystemDescription,
	decisions: ReadonlyArray<Decision>,
	type: string,
): string => {
	const aggregate = description.aggregates.find((each) => each.type === type);
	const mine = decisions.filter((decision) => decision.aggregate === type);
	const lines: Array<string> = ["stateDiagram-v2"];

	// Without phases the picture is the order events were seen in: what a
	// process-mining tool calls the directly-follows graph.
	const placeOf = (decision: Decision): string =>
		decision.phase ?? decision.after ?? "start";

	const reached = (decision: Decision): string | undefined => {
		if (decision.outcome.kind !== "events") return undefined;

		return decision.outcome.phase ?? decision.outcome.events.at(-1);
	};

	const states = [
		...new Set([
			...(aggregate?.phases ?? []),
			...mine.flatMap((decision) => {
				const to = reached(decision);

				return to === undefined ? [placeOf(decision)] : [placeOf(decision), to];
			}),
		]),
	];

	lines.push(...stateLines(states.map((id) => ({ id, label: id }))));

	const first = aggregate?.phases[0] ?? states[0];

	if (first !== undefined) lines.push(`  [*] --> ${nodeIds.phase(first)}`);

	const edges = new Map<string, Array<Decision>>();

	for (const decision of mine) {
		const to = reached(decision);

		if (to === undefined || decision.outcome.kind !== "events") continue;

		if (decision.outcome.events.length === 0) continue;

		const key = JSON.stringify([
			placeOf(decision),
			to,
			decision.command,
			decision.outcome.events,
		]);

		edges.set(key, [...(edges.get(key) ?? []), decision]);
	}

	for (const [key, seen] of edges) {
		const [from, to, command, events] = JSON.parse(key) as [
			string,
			string,
			string,
			ReadonlyArray<string>,
		];

		lines.push(
			`  ${nodeIds.phase(from)} --> ${nodeIds.phase(to)}: ${command} / ${events.join(", ")} (${evidenceLabel(seen)})`,
		);
	}

	return lines.join("\n");
};

/** One of the framework's lifecycles as a state diagram. */
export const lifecycleText = (lifecycle: Lifecycle): string => {
	const lines: Array<string> = [
		"stateDiagram-v2",
		...stateLines(lifecycle.states),
	];

	for (const state of lifecycle.states) {
		if (state.initial === true) {
			lines.push(`  [*] --> ${nodeIds.phase(state.id)}`);
		}
	}

	for (const transition of lifecycle.transitions) {
		lines.push(
			`  ${nodeIds.phase(transition.from)} --> ${nodeIds.phase(transition.to)}: ${transition.operation}`,
		);
	}

	for (const state of lifecycle.states) {
		if (state.terminal === true) {
			lines.push(`  ${nodeIds.phase(state.id)} --> [*]`);
		}
	}

	return lines.join("\n");
};

const privacyText = (description: SystemDescription): string => {
	const lines: Array<string> = ["flowchart LR"];
	const bySource = new Map<
		string,
		Array<(typeof description.personalData)[number]>
	>();

	for (const entry of description.personalData) {
		bySource.set(entry.source, [...(bySource.get(entry.source) ?? []), entry]);
	}

	const ends = new Map<string, string>();

	const endOf = (text: string, shape: (label: string) => string): string => {
		const id = ends.get(text) ?? `x_${ends.size}`;

		if (!ends.has(text)) {
			ends.set(text, id);
			lines.push(`  ${id}${shape(quoted(text))}`);
		}

		return id;
	};

	for (const [source, entries] of bySource) {
		lines.push(`  subgraph ${nodeIds.aggregate(source)}[${quoted(source)}]`);

		for (const entry of entries) {
			const where = entry.schema === "snapshot" ? "snapshot" : entry.event;

			lines.push(
				`    ${nodeIds.field(source, where, entry.path)}[${quoted(`${where}.${entry.path}<br><i>${entry.category}${entry.special ? ", special" : ""}</i>`)}]`,
			);
		}

		lines.push("  end");
	}

	for (const entry of description.personalData) {
		const where = entry.schema === "snapshot" ? "snapshot" : entry.event;
		const field = nodeIds.field(entry.source, where, entry.path);

		const protection = endOf(
			entry.protection === "none" ? "stored in the clear" : entry.protection,
			(label) => `{{${label}}}`,
		);

		lines.push(`  ${field} --> ${protection}`);

		const retention = endOf(
			entry.retention === undefined
				? "kept with no rule"
				: `${entry.retention.keep} from ${entry.retention.from}, then ${entry.retention.then}`,
			(label) => `([${label}])`,
		);

		lines.push(`  ${field} --> ${retention}`);
	}

	return lines.join("\n");
};

/**
 * A description as Mermaid text, for where a viewer cannot go: a README, a
 * pull request, a terminal. `model` draws commands, events, read models and
 * processes; `aggregate` the phases one aggregate moves through; `lifecycle`
 * one of the framework's own state machines; `privacy` each declared field
 * with how it is protected and how long it is kept.
 *
 * An edge from a command to an event is never declared — `decide` is a
 * function — so it is drawn only with the evidence it was seen in.
 */
export const toMermaid = (
	description: SystemDescription,
	view: MermaidView = { view: "model" },
	options?: MermaidOptions,
): string => {
	const decisions = allDecisions(description, options);

	switch (view.view) {
		case "model":
			return modelText(description, decisions);
		case "aggregate":
			return aggregateText(description, decisions, view.aggregate);
		case "lifecycle": {
			const lifecycle = description.lifecycles.find(
				(each) => each.id === view.lifecycle,
			);

			if (lifecycle === undefined) {
				throw new RangeError(
					`${description.name} has no lifecycle named "${view.lifecycle}"`,
				);
			}

			return lifecycleText(lifecycle);
		}
		case "privacy":
			return privacyText(description);
	}
};

/**
 * A description as Mermaid's `eventmodeling` diagram: one frame per command,
 * event, read model and process, in the lanes Event Modeling gives them, the
 * events of each aggregate in a lane of their own. Every relation is stated,
 * none left to the diagram to infer.
 */
export const toEventModel = (
	description: SystemDescription,
	options?: MermaidOptions,
): string => {
	const decisions = allDecisions(description, options);
	const lines: Array<string> = ["eventmodeling", ""];
	const frames = new Map<string, string>();
	const pending: Array<{ readonly id: string; readonly line: () => string }> =
		[];

	let next = 1;

	const frameOf = (id: string): string => {
		const known = frames.get(id);

		if (known !== undefined) return known;

		const frame = String(next).padStart(2, "0");

		next += 1;
		frames.set(id, frame);

		return frame;
	};

	const from = (sources: ReadonlyArray<string>): string =>
		[...new Set(sources)].map((source) => ` ->> ${frameOf(source)}`).join("");

	const name = (text: string): string => text.replace(/[^A-Za-z0-9_]/g, "_");

	const producers = new Map<string, Array<string>>();

	for (const decision of decisions) {
		if (decision.outcome.kind !== "events") continue;

		for (const event of decision.outcome.events) {
			const id = nodeIds.event(decision.aggregate, event);

			producers.set(id, [
				...(producers.get(id) ?? []),
				nodeIds.command(decision.command),
			]);
		}
	}

	const issuers = new Map<string, Array<string>>();

	for (const process of description.processes) {
		for (const command of process.issues) {
			issuers.set(command, [
				...(issuers.get(command) ?? []),
				nodeIds.process(process.name),
			]);
		}
	}

	const commands = new Set(description.commands.map((command) => command.type));

	const put = (id: string, line: () => string): void => {
		frameOf(id);
		pending.push({ id, line });
	};

	for (const command of description.commands) {
		const id = nodeIds.command(command.type);

		put(
			id,
			() =>
				`rf ${frameOf(id)} cmd ${name(command.type)}${from(issuers.get(command.type) ?? [])}`,
		);

		const aggregate = description.aggregates.find(
			(each) => each.type === command.aggregate,
		);

		for (const event of aggregate?.events ?? []) {
			const eventId = nodeIds.event(aggregate!.type, event.type);

			if (frames.has(eventId)) continue;

			if (!(producers.get(eventId) ?? []).includes(id)) continue;

			put(
				eventId,
				() =>
					`rf ${frameOf(eventId)} evt ${name(aggregate!.type)}.${name(event.type)}${from(producers.get(eventId) ?? [])}`,
			);
		}
	}

	for (const aggregate of description.aggregates) {
		for (const event of aggregate.events) {
			const eventId = nodeIds.event(aggregate.type, event.type);

			if (frames.has(eventId)) continue;

			put(
				eventId,
				() =>
					`rf ${frameOf(eventId)} evt ${name(aggregate.type)}.${name(event.type)}${from(producers.get(eventId) ?? [])}`,
			);
		}
	}

	const readers = (
		reads: SystemDescription["projections"][number]["reads"],
	): ReadonlyArray<string> =>
		reads.flatMap((read) =>
			read.events
				.map((event) => nodeIds.event(read.aggregate, event))
				.filter((id) => frames.has(id)),
		);

	for (const projection of description.projections) {
		const id = nodeIds.projection(projection.name, projection.version);

		put(
			id,
			() =>
				`rf ${frameOf(id)} rmo ${name(projectionLabel(projection))}${from(readers(projection.reads))}`,
		);
	}

	for (const process of description.processes) {
		const id = nodeIds.process(process.name);

		put(
			id,
			() =>
				`rf ${frameOf(id)} pcr ${name(process.name)}${from(readers(process.reads))}`,
		);
	}

	// A process may issue a command the registry does not hold; it has no frame.
	for (const [command, sources] of issuers) {
		if (commands.has(command)) continue;

		const id = nodeIds.command(command);

		put(id, () => `rf ${frameOf(id)} cmd ${name(command)}${from(sources)}`);
	}

	lines.push(...pending.map((frame) => frame.line()));

	return lines.join("\n");
};

/**
 * One conversation of a recording as a sequence diagram: everything stored
 * under one correlation id, in log order. The caller's command arrives at the
 * stream it wrote to; a command it cascaded into leaves from that stream, and
 * one a process issued leaves from the stream of the event that caused it. A
 * refusal is a note on the caller, since it stored nothing.
 */
export const toSequence = (
	recording: Recording,
	correlationId: string,
): string => {
	const all = recording.entries.filter(
		(entry): entry is RecordedEvent => entry.kind === "event",
	);

	const byId = new Map(all.map((event) => [event.id, event]));

	const events = all
		.filter((event) => event.correlationId === correlationId)
		.toSorted((a, b) => a.position - b.position);

	const participants = new Map<string, string>();

	const participant = (event: RecordedEvent): string => {
		const label = `${event.aggregateType}/${event.aggregateId}`;
		const known = participants.get(label);

		if (known !== undefined) return known;

		const id = `s${participants.size + 1}`;

		participants.set(label, id);

		return id;
	};

	const body: Array<string> = [];
	let last: { key: string; target: string } | undefined;

	for (const event of events) {
		const target = participant(event);
		const causedBy = byId.get(event.causationId ?? "");

		const source =
			causedBy !== undefined
				? participant(causedBy)
				: last === undefined
					? "caller"
					: last.key.endsWith(`\u0000${event.causationId ?? ""}`)
						? undefined
						: last.target;

		const label =
			causedBy !== undefined
				? `after ${causedBy.type}`
				: (event.causationId ?? "command");

		const key = `${target}\u0000${event.causationId ?? ""}`;

		if (source !== undefined && last?.key !== key) {
			body.push(`  ${source}->>${target}: ${text(label)}`);
		}

		body.push(
			`  Note over ${target}: ${text(event.type)} v${event.version} #35;${event.position}`,
		);

		last = { key, target };
	}

	for (const entry of recording.entries) {
		if (
			entry.kind === "dispatch" &&
			entry.correlationId === correlationId &&
			entry.outcome.status === "refused"
		) {
			body.push(
				`  Note over caller: ${text(entry.command)} refused, ${text(entry.outcome.error)}`,
			);
		}
	}

	return [
		"sequenceDiagram",
		"  participant caller as Caller",
		...[...participants].map(
			([label, id]) => `  participant ${id} as ${text(label)}`,
		),
		...body,
	].join("\n");
};
