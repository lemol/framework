import type { RemixNode } from "remix/component";
import {
	type LoadedRecording,
	type LoadedSystem,
	isMarkerStream,
	short,
} from "../../data.ts";
import type { RecordingEntry } from "../../inspect.ts";
import { to } from "../../links.ts";
import {
	cause,
	chip,
	core,
	empty,
	hatchOf,
	payload,
	seriesOf,
	standingKeys,
	swatch,
	table,
} from "../kit.tsx";

const opWords: Readonly<Record<string, string>> = {
	"erasure-requested": "erasure requested",
	forget: "forgotten",
	"forget-deferred": "forget deferred",
	restrict: "restricted",
	"lift-restriction": "restriction lifted",
	"place-hold": "hold placed",
	"release-hold": "hold released",
	correct: "corrected",
	access: "read",
	"retention-due": "retention due",
	"key-destroyed": "key destroyed",
};

export const opWord = (op: string): string => opWords[op] ?? op;

/**
 * The log in the order it was written, with what happened around it told in
 * place: a refusal where it stored nothing, a forget where its marker lies, a
 * seal where it closes. The core beside it is the same log at a glance.
 */
export const logPage = (
	system: LoadedSystem,
	recording: LoadedRecording,
): RemixNode => {
	const series = seriesOf(recording);
	const refused = recording.dispatches.filter(
		(dispatch) => dispatch.outcome.status === "refused",
	);

	const told = (entry: RecordingEntry): boolean =>
		entry.kind === "event" ||
		entry.kind === "lifecycle" ||
		entry.kind === "integrity" ||
		(entry.kind === "privacy" && entry.position === undefined) ||
		(entry.kind === "dispatch" && entry.outcome.status === "refused");

	const rows = recording.recording.entries.filter(told).map((entry, index) => {
		if (entry.kind === "event") {
			const marker = isMarkerStream(entry.aggregateType);
			const hatch = hatchOf(entry);

			const op = marker
				? recording.privacy.find((each) => each.position === entry.position)
				: undefined;

			return (
				<tr
					key={`e${entry.position}`}
					id={`p${entry.position}`}
					class={marker ? "is-op" : entry.archived === true ? "is-quiet" : ""}
					data-position={entry.position}
				>
					<td class="num">{entry.position}</td>
					<td class="num">{recording.stamp(entry.at)}</td>
					<td data-label="Stream">
						{marker ? (
							<span class="cell-stack">
								{chip("marker", entry.aggregateType)}
								{chip(
									"personal",
									entry.aggregateId,
									to.subject(system.slug, recording.slug, entry.aggregateId),
								)}
							</span>
						) : (
							<a
								class="chip"
								href={to.stream(
									system.slug,
									recording.slug,
									entry.aggregateType,
									entry.aggregateId,
								)}
							>
								{swatch(
									hatch ?? "none",
									`s-${series.get(entry.aggregateType) ?? 1}`,
								)}
								{entry.aggregateType}/{entry.aggregateId}
							</a>
						)}
					</td>
					<td data-label="Event">
						<span class="cell-stack">
							{marker
								? chip("personal", opWord(op?.op ?? entry.type))
								: chip("event", entry.type)}
							<span class="dim">v{entry.version}</span>
							{entry.phase === undefined
								? null
								: chip("aggregate", entry.phase)}
							{entry.archived === true ? chip("quiet", "archived") : null}
						</span>
					</td>
					<td data-label="Holds" class="wide">
						{payload(entry.payload)}
					</td>
					<td data-label="From" class="tight">
						<span class="cell-stack col">
							{entry.correlationId === "" ? (
								<span class="dim">written directly</span>
							) : (
								<a
									class="mono"
									href={to.conversation(
										system.slug,
										recording.slug,
										entry.correlationId,
									)}
								>
									{short(entry.correlationId)}
								</a>
							)}
							{cause(system, entry.causationId)}
						</span>
					</td>
				</tr>
			);
		}

		if (entry.kind === "dispatch") {
			return (
				<tr key={`d${index}`} class="is-refused">
					<td class="num dim">—</td>
					<td class="num">{recording.stamp(entry.at)}</td>
					<td data-label="Stream" class="dim">
						stored nothing
					</td>
					<td data-label="Event">
						<span class="cell-stack">
							{chip("command", entry.command)}
							{chip(
								"refusal",
								entry.outcome.status === "refused"
									? entry.outcome.error
									: "refused",
							)}
						</span>
					</td>
					<td data-label="Holds" class="dim wide">
						{entry.outcome.status === "refused"
							? (entry.outcome.message ?? "Refused by the rules.")
							: null}
					</td>
					<td />
				</tr>
			);
		}

		if (entry.kind === "privacy") {
			return (
				<tr key={`o${index}`} class="is-op">
					<td class="num dim">—</td>
					<td class="num">{recording.stamp(entry.at)}</td>
					<td data-label="Stream">
						{chip(
							"personal",
							entry.subject,
							to.subject(system.slug, recording.slug, entry.subject),
						)}
					</td>
					<td data-label="Event">{chip("personal", opWord(entry.op))}</td>
					<td data-label="Holds" class="dim wide">
						{[
							entry.actor === undefined ? null : `by ${entry.actor}`,
							entry.reason ?? null,
							entry.until === undefined ? null : `until ${entry.until}`,
						]
							.filter((each) => each !== null)
							.join(" · ")}
					</td>
					<td />
				</tr>
			);
		}

		if (entry.kind === "lifecycle") {
			return (
				<tr key={`l${index}`} class="is-seal">
					<td class="num dim">{entry.position ?? "—"}</td>
					<td class="num">{recording.stamp(entry.at)}</td>
					<td data-label="Stream">
						{chip("plain", `${entry.aggregateType}/${entry.aggregateId}`)}
					</td>
					<td data-label="Event">{chip("marker", entry.op)}</td>
					<td data-label="Holds" class="dim wide">
						{entry.op === "tombstone"
							? "Its events are gone from the log, and the id cannot be written again."
							: (entry.reason ?? "")}
					</td>
					<td />
				</tr>
			);
		}

		if (entry.kind === "integrity") {
			return (
				<tr key={`i${index}`} class="is-seal">
					<td class="num">{entry.through}</td>
					<td class="num">{recording.stamp(entry.at)}</td>
					<td data-label="Stream" class="dim">
						the log
					</td>
					<td data-label="Event">
						{chip(
							entry.result !== undefined && entry.result !== "sound"
								? "refusal"
								: "marker",
							entry.op === "seal" ? "sealed" : `verified: ${entry.result}`,
						)}
					</td>
					<td data-label="Holds" class="dim wide">
						{entry.op === "seal"
							? `Positions ${entry.from ?? "?"} to ${entry.through}${entry.signed === true ? ", signed" : ""}.`
							: (entry.breaks
									?.map((each) => `${each.what} at ${each.position}`)
									.join("; ") ?? "")}
					</td>
					<td />
				</tr>
			);
		}

		return null;
	});

	return (
		<>
			<dl class="facts">
				<div>
					<dt>Events</dt>
					<dd>
						{recording.events.length}
						<small>
							{recording.tip > (recording.events.at(-1)?.position ?? 0)
								? `the log ran to ${recording.tip}`
								: `to position ${recording.tip}`}
						</small>
					</dd>
				</div>
				<div>
					<dt>Streams</dt>
					<dd>
						{recording.streams.length}
						<small>
							{
								recording.streams.filter((each) => each.standing !== "live")
									.length
							}{" "}
							archived or deleted
						</small>
					</dd>
				</div>
				<div>
					<dt>Dispatches</dt>
					<dd>
						{recording.dispatches.length}
						<small>{refused.length} refused</small>
					</dd>
				</div>
				<div>
					<dt>Subjects</dt>
					<dd>
						{recording.subjects.length}
						<small>
							{
								recording.subjects.filter((each) => each.status === "forgotten")
									.length
							}{" "}
							forgotten
						</small>
					</dd>
				</div>
			</dl>

			<section>
				<div class="sec-head">
					<h2>In order</h2>
					<div class="only-narrow">{standingKeys()}</div>
				</div>
				{recording.events.length === 0 ? (
					empty(
						"Nothing was stored",
						"This recording holds no event. Dispatch a command and export it again.",
					)
				) : (
					<div class="cored">
						{core(system, recording)}
						{table(
							"log",
							"Every event by position, with what was refused, erased, archived or sealed told where it happened",
							["#", "At", "Stream", "Event", "Holds", "From"],
							rows,
							"stacks flow",
						)}
					</div>
				)}
			</section>
		</>
	);
};
