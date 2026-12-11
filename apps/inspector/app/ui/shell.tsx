import { SchemeToggle } from "@lemol/ui/remix";
import type { Handle, RemixNode } from "remix/component";
import type { LoadedRecording, LoadedSystem } from "../data.ts";
import { to } from "../links.ts";
import { chip, hatchDefs, standings, swatch } from "./kit.tsx";

/** A page's title as the browser's tab tells it. */
export const titleOf = (title: string): string => `${title} · Inspector`;

export type View =
	| "home"
	| "model"
	| "catalog"
	| "privacy"
	| "lifecycles"
	| "aggregate"
	| "log"
	| "subjects"
	| "integrity"
	| "operations"
	| "act";

export interface ShellProps {
	systems: ReadonlyArray<LoadedSystem>;
	system?: LoadedSystem | undefined;
	recording?: LoadedRecording | undefined;
	view: View;
	/** The aggregate, when the view is one. */
	aggregate?: string | undefined;
	title: string;
	lede?: RemixNode | undefined;
	crumbs?: ReadonlyArray<readonly [string, string]> | undefined;
	/**
	 * False where nothing can send the page a stream: a page that holds the
	 * system itself is its only writer, and draws each change as it makes it.
	 */
	follows?: boolean | undefined;
	children?: RemixNode | undefined;
}

/** The sheet's key: every colour the pages use, and what kind of thing it is. */
const kinds = [
	["command", "command"],
	["event", "event"],
	["aggregate", "phase"],
	["readmodel", "read model"],
	["process", "process"],
	["personal", "personal data"],
	["refusal", "refusal"],
	["marker", "marker, seal"],
] as const;

const item = (
	href: string,
	label: RemixNode,
	current: boolean,
	count?: number,
): RemixNode => (
	<li>
		<a href={href} aria-current={current ? "page" : undefined}>
			{label}
			{count === undefined ? null : <span class="count">{count}</span>}
		</a>
	</li>
);

/**
 * How a recording's values stand, said on every page that shows one: a
 * masked recording holds categories, a clear one holds what people wrote.
 */
const valuesChip = (recording: LoadedRecording): RemixNode =>
	recording.recording.values === "masked"
		? chip("personal", "personal values masked")
		: chip("warning", "values in the clear");

const counted = (count: number, one: string): string =>
	`${count.toLocaleString("en")} ${one}${count === 1 ? "" : "s"}`;

/**
 * What part of the log a recording holds, when it is not all of it: said on
 * every page that shows one, since nothing else on the page tells a log that
 * starts midway from one that is whole.
 */
const scopeChip = (recording: LoadedRecording): RemixNode => {
	const scope = recording.recording.scope;

	if (scope === undefined) return null;

	const streams =
		scope.streams === undefined
			? undefined
			: scope.streams.length === 1
				? [scope.streams[0]?.aggregateType, scope.streams[0]?.aggregateId]
						.filter((part) => part !== undefined)
						.join("/")
				: counted(scope.streams.length, "stream");

	const part =
		scope.last === undefined
			? streams
			: `latest ${counted(scope.last, "event")}${streams === undefined ? "" : ` of ${streams}`}`;

	return chip(
		"plain",
		`part of the log: ${part}, log at ${scope.tip.toLocaleString("en")}`,
	);
};

/**
 * The rail, the page's head and its body: the three landmarks of every page.
 * The rail lists what the bundle holds and nothing else — a view with nothing
 * to show is not offered.
 */
export function Shell(handle: Handle<ShellProps>) {
	return () => {
		const {
			systems,
			system,
			recording,
			view,
			aggregate,
			title,
			lede,
			crumbs = [],
			follows,
			children,
		} = handle.props;

		return (
			<div class="shell">
				<a class="skip" href="#main">
					Skip to content
				</a>
				{hatchDefs()}
				<nav class="rail" aria-label="Inspector">
					<a class="brand" href={to.home()}>
						<span class="brand-mark" aria-hidden="true">
							<i class="h-clear" />
							<i />
							<i class="h-sealed" />
							<i class="h-archived" />
							<i class="h-kept-apart" />
						</span>
						<span class="brand-name">Inspector</span>
					</a>

					<div class="rail-group">
						<p class="rail-title">Systems</p>
						<ul class="rail-list">
							{systems.map((each) => (
								<li key={each.slug}>
									<a
										href={to.model(each.slug)}
										aria-current={
											system?.slug === each.slug ? "true" : undefined
										}
									>
										{each.description.name}
										{each.live === undefined ? null : (
											<i
												class="live-dot"
												title={each.live.reachable ? "running" : "unreachable"}
											/>
										)}
									</a>
								</li>
							))}
						</ul>
					</div>

					{system === undefined ? null : (
						<div class="rail-group">
							<p class="rail-title">
								Described
								<b>{system.description.name}</b>
							</p>
							<ul class="rail-list">
								{item(to.model(system.slug), "Model", view === "model")}
								{item(to.catalog(system.slug), "Catalog", view === "catalog")}
								{item(
									to.privacy(system.slug),
									"Privacy map",
									view === "privacy",
									system.description.findings.length || undefined,
								)}
								{item(
									to.lifecycles(system.slug),
									"Lifecycles",
									view === "lifecycles",
								)}
							</ul>
							<ul class="rail-list rail-sub">
								{system.description.aggregates.map((each) =>
									item(
										to.aggregate(system.slug, each.type),
										each.type,
										view === "aggregate" && aggregate === each.type,
									),
								)}
							</ul>
						</div>
					)}

					{system === undefined
						? null
						: system.recordings.map((each) => (
								<div class="rail-group" key={each.slug}>
									<p class="rail-title">
										Recorded
										<b>{each.recording.title ?? `Recording ${each.slug}`}</b>
									</p>
									<ul class="rail-list">
										{item(
											to.log(system.slug, each.slug),
											"Log",
											view === "log" && recording?.slug === each.slug,
											each.events.length,
										)}
										{item(
											to.subjects(system.slug, each.slug),
											"Subjects",
											view === "subjects" && recording?.slug === each.slug,
											each.subjects.length,
										)}
										{item(
											to.integrity(system.slug, each.slug),
											"Integrity",
											view === "integrity" && recording?.slug === each.slug,
										)}
										{item(
											to.operations(system.slug, each.slug),
											"Operations",
											view === "operations" && recording?.slug === each.slug,
										)}
									</ul>
								</div>
							))}

					{system?.live === undefined ||
					system.live.actions.length === 0 ? null : (
						<div class="rail-group">
							<p class="rail-title">
								Playground
								<b>{system.description.name}</b>
							</p>
							<ul class="rail-list">
								{item(
									to.act(system.slug),
									"Act",
									view === "act",
									system.live.actions.length,
								)}
							</ul>
						</div>
					)}

					<div class="rail-foot">
						<ul class="sheet-key" aria-label="Key to the colours">
							{kinds.map(([kind, label]) => (
								<li class="key" key={kind}>
									<i
										class="sw is-kind"
										style={`background-color:var(--k-${kind}-line)`}
									/>
									{label}
								</li>
							))}
						</ul>
						<ul class="sheet-key" aria-label="Key to the hatches">
							{standings.map((each) => (
								<li class="key" key={each.id}>
									{swatch(each.id)}
									{each.label}
								</li>
							))}
						</ul>
						<SchemeToggle size="sm" tone="neutral">
							Light / dark
						</SchemeToggle>
					</div>
				</nav>

				<div class="main">
					<header class="page-head">
						<div>
							{/* One crumb would only repeat what the rail says. */}
							{crumbs.length < 2 ? null : (
								<ol class="crumbs">
									{crumbs.map(([label, href]) => (
										<li key={href}>
											<a href={href}>{label}</a>
										</li>
									))}
								</ol>
							)}
							<h1>{title}</h1>
							{lede === undefined ? null : <p class="lede">{lede}</p>}
						</div>
						{recording === undefined ? null : (
							<div class="standing">
								{/* Shown by the script that makes it work: without one the
								    page is a recording like any other, read when it says. */}
								{system?.live === undefined || follows === false ? null : (
									<button
										type="button"
										class="live"
										hidden
										aria-pressed="true"
										data-live={to.following(system.slug)}
										data-revision={system.live.revision}
										data-events={system.live.events}
										data-reachable={system.live.reachable ? "yes" : "no"}
									>
										<i class="live-dot" aria-hidden="true" />
										<span data-live-label>
											{system.live.reachable
												? `following · tip ${system.live.tip}`
												: "unreachable"}
										</span>
									</button>
								)}
								{scopeChip(recording)}
								{valuesChip(recording)}
								{chip(
									"plain",
									`recorded ${recording.recording.recordedAt.slice(0, 16).replace("T", " ")}`,
								)}
							</div>
						)}
					</header>
					<main class="body" id="main">
						{children}
					</main>
				</div>
			</div>
		);
	};
}
