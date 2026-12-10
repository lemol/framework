import type { RemixNode } from "remix/component";
import {
	type LoadedRecording,
	type LoadedSystem,
	type StreamSummary,
	type SubjectSummary,
	duration,
	isMarkerStream,
	short,
} from "../../data.ts";
import {
	type RecordedEvent,
	type RecordedSpan,
	toSequence,
} from "../../inspect.ts";
import { to } from "../../links.ts";
import {
	cause,
	changedPaths,
	chip,
	diagram,
	empty,
	hatchOf,
	payload,
	seriesOf,
	swatch,
	table,
} from "../kit.tsx";
import { opWord } from "./log.tsx";

/**
 * An event's stream, linked to its page. A marker's stream holds no domain
 * event and has no page of its own: it is told as the marker it is, with the
 * subject it is about.
 */
const streamOf = (
	system: LoadedSystem,
	recording: LoadedRecording,
	event: RecordedEvent,
): RemixNode =>
	isMarkerStream(event.aggregateType) ? (
		<span class="cell-stack">
			{chip("marker", event.aggregateType)}
			{recording.subjects.some((subject) => subject.id === event.aggregateId)
				? chip(
						"personal",
						event.aggregateId,
						to.subject(system.slug, recording.slug, event.aggregateId),
					)
				: chip("personal", event.aggregateId)}
		</span>
	) : (
		<a
			class="chip"
			href={to.stream(
				system.slug,
				recording.slug,
				event.aggregateType,
				event.aggregateId,
			)}
		>
			{event.aggregateType}/{event.aggregateId}
		</a>
	);

const depthOf = (
	span: RecordedSpan,
	byId: ReadonlyMap<string, RecordedSpan>,
): number => {
	let depth = 0;
	let parent = span.parent === undefined ? undefined : byId.get(span.parent);

	while (parent !== undefined && depth < 8) {
		depth += 1;
		parent = parent.parent === undefined ? undefined : byId.get(parent.parent);
	}

	return depth;
};

/** A trace as bars on one time axis: what a dispatch spent its time on. */
const waterfall = (spans: ReadonlyArray<RecordedSpan>): RemixNode => {
	const byId = new Map(spans.map((span) => [span.id, span]));
	const start = Math.min(...spans.map((span) => span.start));

	const end = Math.max(
		...spans.map((span) => span.start + span.durationMs),
		start + 0.001,
	);

	const total = end - start;

	return (
		<ol class="fall">
			{spans
				.toSorted((a, b) => a.start - b.start)
				.map((span) => {
					const depth = depthOf(span, byId);

					return (
						<li key={span.id}>
							<span
								class="name"
								style={`padding-inline-start:${depth * 12}px`}
								title={Object.entries(span.attributes)
									.map(([key, value]) => `${key}: ${value}`)
									.join("\n")}
							>
								{span.name}
							</span>
							<span class="track">
								<i
									class={`bar d-${Math.min(depth, 3)}${span.status === "error" ? " is-error" : ""}`}
									style={`inset-inline-start:${((span.start - start) / total) * 100}%;inline-size:${(span.durationMs / total) * 100}%`}
								/>
							</span>
							<span class="dur">{duration(span.durationMs)}</span>
						</li>
					);
				})}
		</ol>
	);
};

/**
 * Everything stored under one correlation id: who wrote what to which
 * stream, in order, and where the time went.
 */
export const conversationPage = (
	system: LoadedSystem,
	recording: LoadedRecording,
	id: string,
): RemixNode => {
	const events = recording.events.filter((event) => event.correlationId === id);

	const dispatches = recording.dispatches.filter(
		(dispatch) => dispatch.correlationId === id,
	);

	const traces = new Set(
		recording.spans
			.filter((span) => dispatches.some((dispatch) => dispatch.id === span.id))
			.map((span) => span.trace),
	);

	const roots = new Set(dispatches.map((dispatch) => dispatch.id));

	const within = (span: RecordedSpan): boolean => {
		const byId = new Map(recording.spans.map((each) => [each.id, each]));
		let current: RecordedSpan | undefined = span;

		for (let hops = 0; current !== undefined && hops < 12; hops++) {
			if (roots.has(current.id)) return true;

			current =
				current.parent === undefined ? undefined : byId.get(current.parent);
		}

		return false;
	};

	const spans = recording.spans.filter(
		(span) => traces.has(span.trace) && within(span),
	);

	return (
		<>
			<dl class="facts">
				<div>
					<dt>Started by</dt>
					<dd style="font-size:var(--fs-md)">
						<span class="cell-stack">
							{dispatches.length === 0
								? chip("plain", events[0]?.causationId ?? "unknown")
								: dispatches.map((dispatch) =>
										chip("command", dispatch.command),
									)}
						</span>
					</dd>
				</div>
				<div>
					<dt>Stored</dt>
					<dd>
						{events.length}
						<small>
							on {new Set(events.map((each) => each.aggregateId)).size} streams
						</small>
					</dd>
				</div>
				<div>
					<dt>Took</dt>
					<dd>
						{dispatches[0]?.durationMs === undefined
							? "—"
							: duration(dispatches[0].durationMs)}
					</dd>
				</div>
			</dl>

			<section>
				<div class="sec-head">
					<h2>Who wrote what</h2>
					<p>A command that cascades leaves from the stream that started it.</p>
				</div>
				<div class="split">
					{diagram({
						text: toSequence(recording.recording, id),
						label: "The commands and events of this conversation, in order",
					})}
					{table(
						"stored",
						"The events of this conversation, by position",
						["#", "Stream", "Event", "Caused by"],
						events.map((event) => (
							<tr key={event.position}>
								<td class="num">
									<a
										href={to.event(system.slug, recording.slug, event.position)}
									>
										{event.position}
									</a>
								</td>
								<td>{streamOf(system, recording, event)}</td>
								<td>
									<span class="cell-stack">
										{chip("event", event.type)}
										<span class="dim">v{event.version}</span>
									</span>
								</td>
								<td>{cause(system, event.causationId)}</td>
							</tr>
						)),
					)}
				</div>
			</section>

			<section>
				<div class="sec-head">
					<h2>Where the time went</h2>
					<p>The framework's own spans, from the dispatch down.</p>
				</div>
				{spans.length === 0
					? empty(
							"No span was recorded",
							"Provide a span recorder's layer to the run and each dispatch is drawn here, span by span.",
						)
					: waterfall(spans)}
			</section>
		</>
	);
};

/**
 * One stream, version by version: the event, and the state it left behind
 * with what changed marked. A script turns the list into a scrubber.
 */
export const streamPage = (
	system: LoadedSystem,
	recording: LoadedRecording,
	stream: StreamSummary,
): RemixNode => {
	const series = seriesOf(recording).get(stream.type) ?? 1;
	const hasState = stream.events.some((event) => event.state !== undefined);

	return (
		<>
			<dl class="facts">
				<div>
					<dt>Versions</dt>
					<dd>{stream.events.length}</dd>
				</div>
				<div>
					<dt>Standing</dt>
					<dd style="font-size:var(--fs-md)">
						{stream.standing === "live"
							? chip("success", "live")
							: stream.standing === "archived"
								? chip("quiet", "archived")
								: chip("danger", "tombstoned")}
					</dd>
				</div>
				<div>
					<dt>Phase now</dt>
					<dd style="font-size:var(--fs-md)">
						{stream.events.at(-1)?.phase === undefined
							? "—"
							: chip("aggregate", stream.events.at(-1)?.phase)}
					</dd>
				</div>
				<div>
					<dt>About</dt>
					<dd style="font-size:var(--fs-md)">
						<span class="cell-stack">
							{[
								...new Set(
									stream.events.flatMap((event) => event.subjects ?? []),
								),
							].map((subject) =>
								chip(
									"personal",
									subject,
									to.subject(system.slug, recording.slug, subject),
								),
							)}
						</span>
					</dd>
				</div>
			</dl>

			<section>
				<div class="sec-head">
					<h2>Version by version</h2>
					<p>
						{hasState
							? "The state after each event, with what the event changed marked."
							: "No state was folded for this stream: its model was not given, or its payloads are sealed."}
					</p>
				</div>
				{stream.events.length === 0 ? (
					empty(
						"Its events are gone",
						"This stream was tombstoned: the log holds none of its events, and its id cannot be written again.",
					)
				) : (
					<>
						<div class="scrub" data-scrub="versions">
							<label class="label" for="scrub-at">
								Scrub
							</label>
							<div class="scrub-scale">
								<input
									id="scrub-at"
									type="range"
									min={stream.events[0]?.version ?? 1}
									max={stream.events.at(-1)?.version ?? 1}
									value={stream.events.at(-1)?.version ?? 1}
									step={1}
								/>
								<div class="scrub-ticks" aria-hidden="true">
									{stream.events.map((event) => (
										<span key={event.version}>{event.version}</span>
									))}
								</div>
							</div>
							<output for="scrub-at" />
							<label class="key">
								<input type="checkbox" checked /> show every version
							</label>
						</div>
						<ol class="versions" id="versions">
							{stream.events.map((event, index) => {
								const before = stream.events[index - 1]?.state;
								const hatch = hatchOf(event);

								return (
									<li
										class="version"
										key={event.version}
										data-version={event.version}
									>
										<div class="version-n">
											{event.version}
											<small>
												<a
													href={to.event(
														system.slug,
														recording.slug,
														event.position,
													)}
												>
													#{event.position}
												</a>
												<br />
												{recording.stamp(event.at)}
											</small>
										</div>
										<div>
											<h3>
												{swatch(hatch ?? "none", `s-${series}`)}
												{chip("event", event.type)}
												{event.correlationId === ""
													? null
													: cause(
															system,
															event.causationId ?? event.correlationId,
															to.conversation(
																system.slug,
																recording.slug,
																event.correlationId,
															),
														)}
											</h3>
											{payload(event.payload)}
										</div>
										<div>
											<h3>
												<span class="label">State after</span>
												{event.phase === undefined
													? null
													: chip("aggregate", event.phase)}
											</h3>
											{event.state === undefined ? (
												<p class="note">Not folded.</p>
											) : (
												payload(
													event.state,
													new Set(
														before === undefined
															? []
															: changedPaths(before, event.state),
													),
												)
											)}
										</div>
									</li>
								);
							})}
						</ol>
					</>
				)}
			</section>
		</>
	);
};

const statusChip = (subject: SubjectSummary): RemixNode =>
	subject.status === "forgotten"
		? chip("quiet", "forgotten")
		: subject.status === "restricted"
			? chip("warning", "restricted")
			: chip("success", "active");

/** Everyone the recording holds data about, and how each stands. */
export const subjectsPage = (
	system: LoadedSystem,
	recording: LoadedRecording,
): RemixNode => (
	<section>
		<div class="sec-head">
			<h2>Whose data this run holds</h2>
			<p>
				A subject is whoever a declared field is about: the aggregate's own id,
				or the id another field names.
			</p>
		</div>
		{recording.subjects.length === 0
			? empty(
					"No subject",
					"No event of this recording holds a declared personal field.",
				)
			: table(
					"subjects",
					"Each subject, its standing, and what the log holds and did about it",
					["Subject", "Standing", "Events", "Operations", "Last"],
					recording.subjects.map((subject) => (
						<tr key={subject.id}>
							<th scope="row">
								{chip(
									"personal",
									subject.id,
									to.subject(system.slug, recording.slug, subject.id),
								)}
							</th>
							<td>
								<span class="cell-stack">
									{statusChip(subject)}
									{subject.held ? chip("warning", "on hold") : null}
								</span>
							</td>
							<td class="num">{subject.events.length}</td>
							<td class="num">{subject.operations.length}</td>
							<td class="dim">
								{subject.operations.at(-1) === undefined
									? "—"
									: opWord(subject.operations.at(-1)?.op ?? "")}
							</td>
						</tr>
					)),
				)}
	</section>
);

/** One person, as the system holds them: every value, and everything done about them. */
export const subjectPage = (
	system: LoadedSystem,
	recording: LoadedRecording,
	subject: SubjectSummary,
): RemixNode => (
	<>
		<dl class="facts">
			<div>
				<dt>Standing</dt>
				<dd style="font-size:var(--fs-md)">
					<span class="cell-stack">
						{statusChip(subject)}
						{subject.held ? chip("warning", "on hold") : null}
					</span>
				</dd>
			</div>
			<div>
				<dt>Events holding their data</dt>
				<dd>{subject.events.length}</dd>
			</div>
			<div>
				<dt>Read</dt>
				<dd>
					{subject.operations.filter((each) => each.op === "access").length}
					<small>times, by the access record</small>
				</dd>
			</div>
		</dl>

		<section>
			<div class="sec-head">
				<h2>What was done</h2>
				<p>Requests, restrictions, holds, reads and erasure, in order.</p>
			</div>
			{subject.operations.length === 0 ? (
				empty(
					"Nothing yet",
					"No request, restriction, hold or read is recorded for this subject.",
				)
			) : (
				<ol class="timeline">
					{subject.operations.map((operation, index) => (
						<li
							key={index}
							class={
								operation.op === "forget" || operation.op === "key-destroyed"
									? "is-end"
									: ""
							}
						>
							<time>{recording.stamp(operation.at)}</time>
							<span class="pin" />
							<span class="cell-stack">
								{chip("personal", opWord(operation.op))}
								{operation.actor === undefined ? null : (
									<span>by {operation.actor}</span>
								)}
								{operation.reason === undefined ? null : (
									<span class="dim">{operation.reason}</span>
								)}
								{operation.position === undefined ? null : (
									<a
										class="mono"
										href={to.event(
											system.slug,
											recording.slug,
											operation.position,
										)}
									>
										#{operation.position}
									</a>
								)}
							</span>
						</li>
					))}
				</ol>
			)}
		</section>

		<section>
			<div class="sec-head">
				<h2>What the log holds</h2>
				<p>Each event with a declared field about this subject.</p>
			</div>
			{table(
				"held",
				`Events holding data about ${subject.id}`,
				["#", "Stream", "Event", "Holds"],
				subject.events.map((event) => (
					<tr key={event.position}>
						<td class="num">
							<a href={to.event(system.slug, recording.slug, event.position)}>
								{event.position}
							</a>
						</td>
						<td>{streamOf(system, recording, event)}</td>
						<td>{chip("event", event.type)}</td>
						<td>{payload(event.payload)}</td>
					</tr>
				)),
				"stacks",
			)}
		</section>
	</>
);

/** What vouches for the log: the seals over it, and what a verifier found. */
export const integrityPage = (
	system: LoadedSystem,
	recording: LoadedRecording,
): RemixNode => {
	const seals = recording.integrity.filter((entry) => entry.op === "seal");
	const checks = recording.integrity.filter((entry) => entry.op === "verify");
	const sealedTo = Math.max(0, ...seals.map((seal) => seal.through));

	return (
		<>
			<dl class="facts">
				<div>
					<dt>Sealed through</dt>
					<dd>
						{sealedTo}
						<small>of {recording.tip}</small>
					</dd>
				</div>
				<div>
					<dt>Seals</dt>
					<dd>
						{seals.length}
						<small>
							{seals.filter((seal) => seal.signed === true).length} signed
						</small>
					</dd>
				</div>
				<div>
					<dt>Verified</dt>
					<dd style="font-size:var(--fs-md)">
						{checks.length === 0
							? "not in this run"
							: checks.at(-1)?.result === "sound"
								? chip("success", "sound")
								: chip("danger", checks.at(-1)?.result ?? "broken")}
					</dd>
				</div>
				<div>
					<dt>Rewritten or deleted</dt>
					<dd>{recording.lifecycle.length}</dd>
				</div>
			</dl>

			<section>
				<div class="sec-head">
					<h2>Seals</h2>
					<p>
						Each seal hashes the events it covers and chains to the one before
						it.
					</p>
				</div>
				{seals.length === 0
					? empty(
							"This log is not sealed",
							"Install the log sealer and run it, and each seal appears here with the positions it covers. Until then nothing vouches that the log is as it was written.",
						)
					: table(
							"seals",
							"Every seal and the positions it covers",
							["At", "Covers", "Signed"],
							seals.map((seal, index) => (
								<tr key={index}>
									<td class="num">{recording.stamp(seal.at)}</td>
									<td>
										{seal.from ?? "?"} to {seal.through}
									</td>
									<td>
										{seal.signed === true ? "yes" : <span class="dim">no</span>}
									</td>
								</tr>
							)),
						)}
			</section>

			{checks.length === 0 ? null : (
				<section>
					<div class="sec-head">
						<h2>Verifications</h2>
					</div>
					{table(
						"checks",
						"What each verification found",
						["At", "Through", "Result", "Breaks"],
						checks.map((check, index) => (
							<tr
								key={index}
								class={check.result === "sound" ? "" : "is-refused"}
							>
								<td class="num">{recording.stamp(check.at)}</td>
								<td class="num">{check.through}</td>
								<td>
									{check.result === "sound"
										? chip("success", "sound")
										: chip("danger", check.result ?? "broken")}
								</td>
								<td>
									{check.breaks?.map((each) => (
										<div key={each.position}>
											<a
												href={to.event(
													system.slug,
													recording.slug,
													each.position,
												)}
											>
												#{each.position}
											</a>{" "}
											{each.what}
										</div>
									)) ?? <span class="dim">none</span>}
								</td>
							</tr>
						)),
					)}
				</section>
			)}

			{recording.lifecycle.length === 0 ? null : (
				<section>
					<div class="sec-head">
						<h2>Rewritten or deleted</h2>
						<p>What changed the log after it was written, and why.</p>
					</div>
					{table(
						"changes",
						"Tombstones and rewrites",
						["At", "What", "Stream", "Why"],
						recording.lifecycle.map((entry, index) => (
							<tr key={index}>
								<td class="num">{recording.stamp(entry.at)}</td>
								<td>{chip("marker", entry.op)}</td>
								<td>
									{entry.aggregateType}/{entry.aggregateId}
								</td>
								<td class="dim">{entry.reason ?? "—"}</td>
							</tr>
						)),
					)}
				</section>
			)}
		</>
	);
};

const median = (values: ReadonlyArray<number>): number => {
	const sorted = values.toSorted((a, b) => a - b);

	return sorted[Math.floor(sorted.length / 2)] ?? 0;
};

/** How the run went: who is behind, what was refused, where the time goes. */
export const operationsPage = (
	system: LoadedSystem,
	recording: LoadedRecording,
): RemixNode => {
	const commands = [
		...new Set(recording.dispatches.map((dispatch) => dispatch.command)),
	];

	const names = [...new Set(recording.spans.map((span) => span.name))];

	const totals = names
		.map((name) => {
			const durations = recording.spans
				.filter((span) => span.name === name)
				.map((span) => span.durationMs);

			return {
				name,
				count: durations.length,
				total: durations.reduce((all, each) => all + each, 0),
				median: median(durations),
			};
		})
		.toSorted((a, b) => b.total - a.total);

	const most = Math.max(0.001, ...totals.map((each) => each.total));

	return (
		<>
			<section>
				<div class="sec-head">
					<h2>Consumers</h2>
					<p>
						Where each read model, process or subscription stood when the
						recording was made, against the log's tip at {recording.tip}.
					</p>
				</div>
				{recording.consumers.length === 0
					? empty(
							"No checkpoint",
							"Nothing in this store reads the log behind a checkpoint: its read models are written in the dispatch's own transaction.",
						)
					: table(
							"consumers",
							"Each consumer's position and how far behind the tip it is",
							[
								"Consumer",
								"Kind",
								"Position",
								"Read through the log",
								"Set aside",
							],
							recording.consumers.map((consumer) => {
								const behind = Math.max(0, recording.tip - consumer.position);

								// A read model written in the dispatch's own transaction
								// moves no checkpoint: it is never behind, whatever one says.
								const inline = system.description.projections.some(
									(projection) =>
										projection.runs === "inline" &&
										projection.name === consumer.name.split("@")[0],
								);

								return (
									<tr key={consumer.name}>
										<th scope="row">
											{chip(
												consumer.role === "process" ? "process" : "readmodel",
												consumer.name,
											)}
										</th>
										<td>{inline ? "inline projection" : consumer.role}</td>
										<td class="num">{inline ? "—" : consumer.position}</td>
										<td>
											{inline ? (
												<span class="dim">
													written in the dispatch, never behind
												</span>
											) : (
												<div class="lag">
													<div class="lag-track">
														<i
															class="lag-fill"
															style={`inline-size:${recording.tip === 0 ? 100 : Math.min(100, (consumer.position / recording.tip) * 100)}%`}
														/>
													</div>
													{behind === 0
														? chip("success", "at the tip")
														: chip("warning", `${behind} behind`)}
												</div>
											)}
										</td>
										<td>
											<span class="cell-stack">
												{consumer.outcome === undefined
													? null
													: chip("warning", consumer.outcome)}
												{(consumer.parked ?? []).map((stream) =>
													chip("refusal", `parked ${stream}`),
												)}
												{consumer.deadLetters === undefined
													? null
													: chip(
															"refusal",
															`${consumer.deadLetters} dead-lettered`,
														)}
												{consumer.outcome === undefined &&
												(consumer.parked ?? []).length === 0 &&
												consumer.deadLetters === undefined ? (
													<span class="dim">nothing</span>
												) : null}
											</span>
										</td>
									</tr>
								);
							}),
						)}
			</section>

			{recording.messages.length === 0 ? null : (
				<section>
					<div class="sec-head">
						<h2>Queues</h2>
						<p>
							What the queues held when the recording was made, told by how each
							message stood. What a message carries is never read.
						</p>
					</div>
					{table(
						"cap-queues",
						"Each queued message and how it stands",
						["Queue", "Message", "Stands", "Attempts", "Since", "Due"],
						recording.messages.map((message) => (
							<tr
								key={`${message.queue}/${message.id}`}
								class={message.state === "dead" ? "is-refused" : undefined}
							>
								<th scope="row">{message.queue}</th>
								<td>
									<code class="id">{message.id}</code>
								</td>
								<td>
									{chip(
										message.state === "dead"
											? "refusal"
											: message.state === "done"
												? "success"
												: message.state === "delivering"
													? "warning"
													: "plain",
										message.state === "dead" ? "dead letter" : message.state,
									)}
								</td>
								<td class="num">{message.attempts ?? "—"}</td>
								<td class="num">{recording.stamp(message.at)}</td>
								<td class="num">
									{message.dueAt === undefined
										? "—"
										: recording.stamp(message.dueAt)}
								</td>
							</tr>
						)),
					)}
				</section>
			)}

			<section>
				<div class="sec-head">
					<h2>Dispatches</h2>
					<p>By command: how many were accepted, how many refused and why.</p>
				</div>
				{recording.dispatches.length === 0
					? empty(
							"No dispatch was recorded",
							"Provide a span recorder's layer to the run: a refusal stores nothing, so only the spans can tell it.",
						)
					: table(
							"dispatches",
							"Dispatches by command",
							["Command", "Accepted", "Refused", "Median"],
							commands.map((command) => {
								const all = recording.dispatches.filter(
									(dispatch) => dispatch.command === command,
								);

								const refused = all.flatMap((dispatch) =>
									dispatch.outcome.status === "refused"
										? [dispatch.outcome.error]
										: [],
								);

								return (
									<tr key={command}>
										<th scope="row">{chip("command", command)}</th>
										<td class="num">{all.length - refused.length}</td>
										<td>
											<span class="cell-stack">
												{refused.length === 0 ? (
													<span class="dim">none</span>
												) : (
													[...new Set(refused)].map((error) =>
														chip(
															"refusal",
															`${error} ×${refused.filter((each) => each === error).length}`,
														),
													)
												)}
											</span>
										</td>
										<td class="num">
											{duration(
												median(all.map((dispatch) => dispatch.durationMs ?? 0)),
											)}
										</td>
									</tr>
								);
							}),
						)}
			</section>

			{totals.length === 0 ? null : (
				<section>
					<div class="sec-head">
						<h2>Where the time goes</h2>
						<p>The framework's spans, by the total each took over the run.</p>
					</div>
					<ol class="fall">
						{totals.map((each) => (
							<li key={each.name}>
								<span class="name">
									{each.name} <span class="dim">×{each.count}</span>
								</span>
								<span class="track">
									<i
										class="bar"
										style={`inset-inline-start:0;inline-size:${(each.total / most) * 100}%`}
									/>
								</span>
								<span class="dur">{duration(each.total)}</span>
							</li>
						))}
					</ol>
				</section>
			)}

			{recording.messages.length === 0 ? null : (
				<section>
					<div class="sec-head">
						<h2>Queues</h2>
					</div>
					{table(
						"messages",
						"Messages and where each stands",
						["Queue", "Message", "State", "Attempts"],
						recording.messages.map((message) => (
							<tr key={message.id}>
								<th scope="row">{message.queue}</th>
								<td class="mono">{message.label ?? short(message.id)}</td>
								<td>
									{chip(
										message.state === "dead"
											? "danger"
											: message.state === "done"
												? "success"
												: "plain",
										message.state,
									)}
								</td>
								<td class="num">{message.attempts ?? 0}</td>
							</tr>
						)),
					)}
				</section>
			)}
		</>
	);
};
