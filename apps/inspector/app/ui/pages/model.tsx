import type { RemixNode } from "remix/component";
import type { LoadedSystem } from "../../data.ts";
import { toEventModel, toMermaid } from "../../inspect.ts";
import { to } from "../../links.ts";
import {
	arrow,
	chip,
	diagram,
	evidence,
	kindKeys,
	sameOutcomes,
	table,
} from "../kit.tsx";

const modelKeys = kindKeys([
	["command", "command"],
	["event", "event"],
	["personal", "event holding personal data"],
	["readmodel", "read model"],
	["process", "process"],
]);

/**
 * What the system is made of, drawn from its definitions. A command runs to
 * an event only where a spec, a recording or an exploration saw it store one:
 * otherwise it runs to its aggregate, which is all the code declares.
 */
export const modelPage = (system: LoadedSystem, lanes: boolean): RemixNode => {
	const { description } = system;

	// Which phase a decision was made in is the aggregate page's to tell: here
	// a command and what it stores is one row, whatever the phase.
	const stores = sameOutcomes(
		description.decisions
			.filter((decision) => decision.outcome.kind === "events")
			.map((decision) =>
				decision.outcome.kind === "events"
					? {
							...decision,
							outcome: { kind: "events", events: decision.outcome.events },
						}
					: decision,
			),
	);

	const known = new Set(description.aggregates.map((each) => each.type));

	// A read model also handles the framework's own markers, which are events
	// of no aggregate of the system: drawn as markers, and linked nowhere.
	const read = (aggregate: string, event: string): RemixNode =>
		known.has(aggregate)
			? chip(
					"event",
					`${aggregate}.${event}`,
					to.aggregate(system.slug, aggregate),
				)
			: chip("marker", `${aggregate}.${event}`);

	return (
		<>
			<dl class="facts">
				<div>
					<dt>Commands</dt>
					<dd>{description.commands.length}</dd>
				</div>
				<div>
					<dt>Aggregates</dt>
					<dd>
						{description.aggregates.length}
						<small>
							{description.aggregates.reduce(
								(all, each) => all + each.events.length,
								0,
							)}{" "}
							event types
						</small>
					</dd>
				</div>
				{description.projections.length === 0 ? null : (
					<div>
						<dt>Read models</dt>
						<dd>{description.projections.length}</dd>
					</div>
				)}
				{description.processes.length === 0 ? null : (
					<div>
						<dt>Processes</dt>
						<dd>{description.processes.length}</dd>
					</div>
				)}
				<div>
					<dt>Personal fields</dt>
					<dd>
						{description.personalData.length}
						<small>
							{description.findings.length === 0
								? "nothing to answer for"
								: `${description.findings.length} to answer for`}
						</small>
					</dd>
				</div>
			</dl>

			<section>
				<div class="sec-head">
					<h2>{lanes ? "In lanes" : "As a flow"}</h2>
					<p>
						{lanes ? (
							<a href={to.model(system.slug)}>Draw it as a flow</a>
						) : (
							<a href={to.lanes(system.slug)}>Draw it in lanes</a>
						)}
					</p>
				</div>
				<>
					{diagram({
						text: lanes ? toEventModel(description) : toMermaid(description),
						label: `The model of ${description.name}: its commands, the events they store, and what reads them`,
						keys: modelKeys,
					})}
					{table(
						"stores",
						"What each command was seen to store",
						["Command", "Stores", "Seen in"],
						stores.length === 0 ? (
							<tr>
								<td colSpan={3} class="dim">
									No spec, recording or exploration is in this bundle, so no
									command is drawn to an event.
								</td>
							</tr>
						) : (
							stores.map(({ decision, sources }, index) => (
								<tr key={index} data-node={`c_${decision.command}`}>
									<th scope="row">{chip("command", decision.command)}</th>
									<td>
										<span class="cell-stack">
											{decision.outcome.kind === "events"
												? decision.outcome.events.map((event) => (
														<span class="cell-stack" key={event}>
															{arrow()}
															{chip(
																"event",
																event,
																known.has(decision.aggregate)
																	? to.aggregate(
																			system.slug,
																			decision.aggregate,
																		)
																	: undefined,
															)}
														</span>
													))
												: null}
										</span>
									</td>
									<td class="tight">
										<span class="cell-stack">
											{sources.map((source) => evidence(source))}
										</span>
									</td>
								</tr>
							))
						),
					)}
				</>
			</section>

			<section>
				<div class="sec-head">
					<h2>Who reads what</h2>
					<p>
						Declared in code: a read model or a process lists the events it
						handles.
					</p>
				</div>
				{description.projections.length + description.processes.length === 0
					? null
					: table(
							"readers",
							"Read models and processes, and the events each handles",
							["Reader", "Runs", "Reads", "Issues"],
							[
								...description.projections.map((projection) => (
									<tr key={`p${projection.name}${projection.version}`}>
										<th scope="row">
											{chip(
												"readmodel",
												projection.version > 1
													? `${projection.name} v${projection.version}`
													: projection.name,
											)}
										</th>
										<td>{projection.runs}</td>
										<td>
											<span class="cell-stack">
												{projection.reads.flatMap((each) =>
													each.events.map((event) =>
														read(each.aggregate, event),
													),
												)}
											</span>
										</td>
										<td class="dim">nothing</td>
									</tr>
								)),
								...description.processes.map((process) => (
									<tr key={`m${process.name}`}>
										<th scope="row">{chip("process", process.name)}</th>
										<td>after commit</td>
										<td>
											<span class="cell-stack">
												{process.reads.flatMap((each) =>
													each.events.map((event) =>
														read(each.aggregate, event),
													),
												)}
											</span>
										</td>
										<td>
											<span class="cell-stack">
												{process.issues.map((command) =>
													chip("command", command),
												)}
											</span>
										</td>
									</tr>
								)),
							],
						)}
			</section>
		</>
	);
};
