import { Callout } from "@lemol/ui/remix";
import type { RemixNode } from "remix/component";
import type { LoadedSystem } from "../../data.ts";
import {
	type AggregateDescription,
	type FieldDescription,
	type PersonalDataDescription,
	toMermaid,
} from "../../inspect.ts";
import { to } from "../../links.ts";
import {
	arrow,
	chip,
	diagram,
	empty,
	evidence,
	kindKeys,
	type Outcome,
	sameOutcomes,
	swatch,
	table,
} from "../kit.tsx";

/** The hatch a protection is drawn with, the same one its values carry in a log. */
const hatchOfProtection = (protection: string): string =>
	protection === "none"
		? "clear"
		: protection === "kept-apart"
			? "kept-apart"
			: "sealed";

const protectionChip = (protection: string): RemixNode => (
	<span class="chip">
		{swatch(hatchOfProtection(protection))}
		{protection === "none" ? "stored in the clear" : protection}
	</span>
);

const subjectWords = (subject: string | undefined): RemixNode =>
	subject === undefined ? (
		"nobody"
	) : subject === "aggregate" ? (
		"the aggregate itself"
	) : (
		<span>
			whoever <code>{subject}</code> names
		</span>
	);

const personalCell = (field: FieldDescription): RemixNode =>
	field.personal !== undefined ? (
		<span class="cell-stack">
			{chip(
				"personal",
				field.personal.special
					? `${field.personal.category} · special`
					: field.personal.category,
			)}
			<span class="dim">of {subjectWords(field.personal.subject)}</span>
		</span>
	) : field.notPersonal === true ? (
		<span class="dim">declared not personal</span>
	) : null;

interface FieldGroup {
	readonly id: string;
	/** What names the group, in its first row: the cell spans its fields. */
	readonly head: RemixNode;
	readonly fields: ReadonlyArray<FieldDescription>;
}

/**
 * One ruled table for a kind of thing: each one named once, beside the
 * fields it carries. The personal column is drawn only where a field of the
 * table is declared, one way or the other.
 */
const fieldTable = (
	id: string,
	caption: string,
	name: string,
	groups: ReadonlyArray<FieldGroup>,
): RemixNode => {
	const declares = groups.some((group) =>
		group.fields.some(
			(field) => field.personal !== undefined || field.notPersonal === true,
		),
	);

	return table(
		id,
		caption,
		[name, "Field", "Type", ...(declares ? ["Personal"] : [])],
		groups.flatMap((group) =>
			group.fields.length === 0
				? [
						<tr key={group.id} id={group.id} class="starts">
							<th scope="row" class="group">
								{group.head}
							</th>
							<td colSpan={declares ? 3 : 2} class="dim">
								carries no field
							</td>
						</tr>,
					]
				: group.fields.map((field, index) => (
						<tr
							key={`${group.id}.${field.path}`}
							id={index === 0 ? group.id : undefined}
							class={index === 0 ? "starts" : undefined}
						>
							{index === 0 ? (
								<th
									scope="rowgroup"
									class="group"
									rowSpan={group.fields.length}
								>
									{group.head}
								</th>
							) : null}
							<td class="mono">
								{field.path}
								{field.optional ? <span class="dim">?</span> : null}
							</td>
							<td class="mono dim">{field.type}</td>
							{declares ? <td>{personalCell(field)}</td> : null}
						</tr>
					)),
		),
	);
};

/** Every command, event, read model and process, with the fields each carries. */
export const catalogPage = (system: LoadedSystem): RemixNode => {
	const { description } = system;

	return (
		<>
			<section>
				<div class="sec-head">
					<h2>Commands</h2>
					<p>What the system accepts, and which aggregate each addresses.</p>
				</div>
				{fieldTable(
					"commands",
					"Every command and the fields it carries",
					"Command",
					description.commands.map((command) => ({
						id: `c-${command.type}`,
						head: (
							<span class="cell-stack col">
								{chip("command", command.type)}
								{command.aggregate === undefined ? null : (
									<span class="to-phase">
										{arrow()}
										{chip(
											"aggregate",
											command.aggregate,
											to.aggregate(system.slug, command.aggregate),
										)}
									</span>
								)}
								{command.workflow === "decision"
									? chip("plain", "decides over a query")
									: null}
								{command.allowedWhenRestricted
									? chip("quiet", "runs while restricted")
									: null}
							</span>
						),
						fields: command.fields,
					})),
				)}
			</section>

			{description.aggregates.map((aggregate) => (
				<section key={aggregate.type}>
					<div class="sec-head">
						<h2>
							<a href={to.aggregate(system.slug, aggregate.type)}>
								{aggregate.type}
							</a>{" "}
							events
						</h2>
						<span class="cell-stack">
							{protectionChip(aggregate.protection)}
							{chip("plain", `schema v${aggregate.schemaVersion}`)}
							{aggregate.snapshots ? chip("plain", "snapshots") : null}
						</span>
					</div>
					{fieldTable(
						`events-${aggregate.type}`,
						`Every event of ${aggregate.type} and the fields it carries`,
						"Event",
						aggregate.events.map((event) => ({
							id: `e-${aggregate.type}-${event.type}`,
							head: (
								<span class="cell-stack col">
									{chip("event", event.type)}
									{event.upcastsFrom.length === 0
										? null
										: chip(
												"quiet",
												`upcasts from v${event.upcastsFrom.join(", v")}`,
											)}
								</span>
							),
							fields: event.fields,
						})),
					)}
				</section>
			))}

			<section>
				<div class="sec-head">
					<h2>Read models</h2>
					<p>
						What each does when a subject is forgotten, restricted or corrected.
						A model over personal data with no forget is a finding.
					</p>
				</div>
				{description.projections.length === 0
					? empty(
							"No read model is described",
							"Pass the system's projections to describeSystem to list them here.",
						)
					: table(
							"hooks",
							"Each read model, how it runs, and the operations it answers",
							[
								"Read model",
								"Runs",
								"Forget",
								"Restrict",
								"Correct",
								"Export",
								"Reset",
							],
							description.projections.map((projection) => (
								<tr key={`${projection.name}${projection.version}`}>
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
										{projection.hooks.forget === "missing"
											? chip("danger", "missing")
											: projection.hooks.forget === "function"
												? chip("success", "erases its rows")
												: chip("plain", "holds nothing personal")}
									</td>
									<td>
										{projection.hooks.restrict ? (
											"yes"
										) : (
											<span class="dim">no</span>
										)}
									</td>
									<td>
										{projection.hooks.correct ? (
											"yes"
										) : (
											<span class="dim">no</span>
										)}
									</td>
									<td>
										{projection.hooks.export ? (
											"yes"
										) : (
											<span class="dim">no</span>
										)}
									</td>
									<td>
										{projection.hooks.reset ? (
											"yes"
										) : (
											<span class="dim">no</span>
										)}
									</td>
								</tr>
							)),
						)}
			</section>
		</>
	);
};

const retentionWords = (entry: PersonalDataDescription): RemixNode =>
	entry.retention === undefined ? (
		chip("warning", "kept with no rule")
	) : (
		<span>
			{entry.retention.keep} from {entry.retention.from}, then{" "}
			{entry.retention.then}
			{entry.retention.keepAtLeast === undefined ? null : (
				<span class="dim"> · at least {entry.retention.keepAtLeast}</span>
			)}
		</span>
	);

/**
 * What the system holds about people: each declared field, whose it is, how
 * it is protected and how long it is kept — and what is missing, first.
 */
export const privacyPage = (system: LoadedSystem): RemixNode => {
	const { description } = system;
	const categories = new Set(
		description.personalData.map((entry) => entry.category),
	);

	const bearing = new Set(
		description.personalData.map((entry) => `${entry.source}.${entry.event}`),
	);

	const readers = description.projections.filter((projection) =>
		projection.reads.some((read) =>
			read.events.some((event) => bearing.has(`${read.aggregate}.${event}`)),
		),
	);

	return (
		<>
			<dl class="facts">
				<div>
					<dt>Declared fields</dt>
					<dd>{description.personalData.length}</dd>
				</div>
				<div>
					<dt>Categories</dt>
					<dd>
						{categories.size}
						<small>{[...categories].join(", ") || "none"}</small>
					</dd>
				</div>
				<div>
					<dt>Special categories</dt>
					<dd>
						{description.personalData.filter((entry) => entry.special).length}
					</dd>
				</div>
				<div>
					<dt>With a retention rule</dt>
					<dd>
						{
							description.personalData.filter(
								(entry) => entry.retention !== undefined,
							).length
						}
						<small>of {description.personalData.length}</small>
					</dd>
				</div>
			</dl>

			{description.findings.length === 0 ? null : (
				<section>
					<div class="sec-head">
						<h2>To answer for</h2>
						<p>
							What the declarations leave open. Each names the rule it comes
							from.
						</p>
					</div>
					{description.findings.map((finding, index) => (
						<Callout
							key={index}
							tone={finding.rule.includes("without") ? "warning" : "danger"}
							title={finding.message}
							description={
								<span class="cell-stack">
									<span class="mono">{finding.rule}</span>
									{chip(
										"plain",
										finding.origin === "policy"
											? "from the policy"
											: "from the description",
									)}
								</span>
							}
						/>
					))}
				</section>
			)}

			<section>
				<div class="sec-head">
					<h2>Field by field</h2>
					<p>
						A value is drawn in a log with the hatch of its protection here.
					</p>
				</div>
				{description.personalData.length === 0 ? (
					empty(
						"No field is declared personal",
						"Wrap a field's schema in personal(...) and it is listed here, with whose it is and how it is kept.",
					)
				) : (
					<>
						{diagram({
							text: toMermaid(description, { view: "privacy" }),
							label: `Each personal field of ${description.name}, drawn to its protection and its retention`,
							keys: kindKeys([["personal", "declared field"]]),
						})}
						{table(
							"personal",
							"Every declared field, whose it is, how it is protected and how long it is kept",
							["Field", "Category", "Whose", "Protection", "Kept"],
							description.personalData.map((entry, index) => (
								<tr key={index}>
									<th scope="row">
										<span class="cell-stack col">
											<span class="mono">
												{entry.event}.{entry.path}
											</span>
											<span class="dim">
												{entry.source}
												{entry.schema === "snapshot" ? " snapshot" : ""}
											</span>
										</span>
									</th>
									<td>
										{chip(
											"personal",
											entry.special
												? `${entry.category} · special`
												: entry.category,
										)}
									</td>
									<td>{subjectWords(entry.subject)}</td>
									<td>{protectionChip(entry.protection)}</td>
									<td>{retentionWords(entry)}</td>
								</tr>
							)),
							"stacks",
						)}
					</>
				)}
			</section>

			{readers.length === 0 ? null : (
				<section>
					<div class="sec-head">
						<h2>Where it is copied</h2>
						<p>
							Read models that handle an event holding a declared field, and
							what each does at a forget.
						</p>
					</div>
					{table(
						"copies",
						"Read models over personal data",
						["Read model", "Reads", "At a forget"],
						readers.map((projection) => (
							<tr key={`${projection.name}${projection.version}`}>
								<th scope="row">
									{chip(
										"readmodel",
										projection.version > 1
											? `${projection.name} v${projection.version}`
											: projection.name,
									)}
								</th>
								<td>
									<span class="cell-stack">
										{projection.reads.flatMap((read) =>
											read.events
												.filter((event) =>
													bearing.has(`${read.aggregate}.${event}`),
												)
												.map((event) =>
													chip("personal", `${read.aggregate}.${event}`),
												),
										)}
									</span>
								</td>
								<td>
									{projection.hooks.forget === "missing"
										? chip("danger", "keeps the copy")
										: projection.hooks.forget === "function"
											? chip("success", "erases its rows")
											: chip("plain", "holds nothing personal")}
								</td>
							</tr>
						)),
					)}
				</section>
			)}
		</>
	);
};

/** The framework's own state machines: what every system built on it moves through. */
export const lifecyclesPage = (system: LoadedSystem): RemixNode => (
	<>
		{system.description.lifecycles.map((lifecycle) => (
			<section key={lifecycle.id} id={lifecycle.id}>
				<div class="sec-head">
					<h2>{lifecycle.title}</h2>
					<p>{lifecycle.summary}</p>
				</div>
				<div class="split">
					{diagram({
						text: toMermaid(system.description, {
							view: "lifecycle",
							lifecycle: lifecycle.id,
						}),
						label: `The states of ${lifecycle.title} and the operations that move between them`,
					})}
					{table(
						`t-${lifecycle.id}`,
						`Each move of ${lifecycle.title}, and the operation that makes it`,
						["From", "To", "By"],
						lifecycle.transitions.map((transition, index) => (
							<tr key={index}>
								<th scope="row">{chip("aggregate", transition.from)}</th>
								<td class="tight">
									<span class="to-phase">
										{arrow()}
										{chip("aggregate", transition.to)}
									</span>
								</td>
								<td>
									<span class="cell-stack col">
										<span class="mono">{transition.operation}</span>
										<span class="dim">{transition.note}</span>
										{transition.marker === undefined
											? null
											: chip("marker", transition.marker)}
									</span>
								</td>
							</tr>
						)),
					)}
				</div>
			</section>
		))}
	</>
);

const outcome = ({ decision, sources }: Outcome): RemixNode => (
	<div class="outcome">
		{decision.outcome.kind === "events" ? (
			<>
				<span class="cell-stack">
					{decision.outcome.events.map((event) => chip("event", event))}
				</span>
				{decision.outcome.phase === undefined ? null : (
					<span class="to-phase">
						{arrow()}
						{decision.outcome.phase}
					</span>
				)}
			</>
		) : (
			chip("refusal", decision.outcome.error)
		)}
		<span class="cell-stack">{sources.map((source) => evidence(source))}</span>
	</div>
);

/**
 * One aggregate: the phases its state moves through, and — phase by command
 * — what the rules decide. An empty cell was never tried, which is not the
 * same as refused.
 */
export const aggregatePage = (
	system: LoadedSystem,
	aggregate: AggregateDescription,
): RemixNode => {
	const { description } = system;
	const decisions = description.decisions.filter(
		(decision) => decision.aggregate === aggregate.type,
	);

	const commands = [
		...new Set([
			...description.commands
				.filter((command) => command.aggregate === aggregate.type)
				.map((command) => command.type),
			...decisions.map((decision) => decision.command),
		]),
	];

	const phases = [
		...aggregate.phases,
		...(decisions.some((decision) => decision.phase === undefined)
			? ["any phase"]
			: []),
	];

	const at = (phase: string, command: string) =>
		sameOutcomes(
			decisions.filter(
				(decision) =>
					decision.command === command &&
					(decision.phase ?? "any phase") === phase,
			),
		);

	return (
		<>
			<dl class="facts">
				<div>
					<dt>Events</dt>
					<dd>{aggregate.events.length}</dd>
				</div>
				<div>
					<dt>Phases</dt>
					<dd>
						{aggregate.phases.length}
						<small>
							{aggregate.hasModel ? "from its model" : "no model was given"}
						</small>
					</dd>
				</div>
				<div>
					<dt>Stored</dt>
					<dd style="font-size:var(--fs-md)">
						{protectionChip(aggregate.protection)}
					</dd>
				</div>
				<div>
					<dt>Its data is about</dt>
					<dd style="font-size:var(--fs-md)">
						{subjectWords(aggregate.subject)}
					</dd>
				</div>
			</dl>

			<section>
				<div class="sec-head">
					<h2>What the rules decide</h2>
					<ul class="keys">
						<li class="key">
							<span class="ev ev-recording">seen</span> in a recording
						</li>
						<li class="key">
							<span class="ev ev-spec">spec</span> stated by a spec
						</li>
						<li class="key">
							<span class="ev ev-explored">explored</span> tried against the
							rules
						</li>
						<li class="key">
							<i class="sw" style="background:var(--canvas)" /> blank: never
							tried
						</li>
					</ul>
				</div>
				{decisions.length === 0 ? (
					empty(
						"No decision is known",
						"Give describeSystem the aggregate's model and a recording, a spec's evidence or an exploration, and each decision is listed here by phase.",
					)
				) : (
					<div
						class="tbl-wrap"
						tabIndex={0}
						role="region"
						aria-labelledby="matrix"
					>
						<table class="tbl matrix">
							<caption id="matrix">
								Each phase of {aggregate.type} against each command: the events
								stored and the phase reached, or the refusal
							</caption>
							<thead>
								<tr>
									<th scope="col">Phase</th>
									{commands.map((command) => (
										<th scope="col" key={command}>
											{command}
										</th>
									))}
								</tr>
							</thead>
							<tbody>
								{phases.map((phase) => (
									<tr key={phase}>
										<th scope="row">
											{phase === "any phase"
												? chip("quiet", phase)
												: chip("aggregate", phase)}
										</th>
										{commands.map((command) => {
											const found = at(phase, command);

											return found.length === 0 ? (
												<td key={command} class="is-empty" />
											) : (
												<td key={command}>
													{found.map((each) => outcome(each))}
												</td>
											);
										})}
									</tr>
								))}
							</tbody>
						</table>
					</div>
				)}
			</section>

			{aggregate.phases.length === 0 ? null : (
				<section>
					<div class="sec-head">
						<h2>Phases</h2>
						<p>
							Each arrow is a decision that stored events, labelled with the
							command, the events and where it was seen.
						</p>
					</div>
					{diagram({
						text: toMermaid(description, {
							view: "aggregate",
							aggregate: aggregate.type,
						}),
						label: `The phases of ${aggregate.type} and the commands that move between them`,
					})}
				</section>
			)}

			{aggregate.retention.length === 0 ? null : (
				<section>
					<div class="sec-head">
						<h2>Retention</h2>
					</div>
					{table(
						"retention",
						`How long ${aggregate.type} keeps each category`,
						["Category", "Kept", "From", "Then"],
						aggregate.retention.map((rule) => (
							<tr key={rule.category}>
								<th scope="row">{chip("personal", rule.category)}</th>
								<td>{rule.keep}</td>
								<td>{rule.from}</td>
								<td>{rule.then}</td>
							</tr>
						)),
					)}
				</section>
			)}
		</>
	);
};
