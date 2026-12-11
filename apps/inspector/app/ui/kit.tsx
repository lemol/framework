import { render } from "pele";
import { type RemixNode, unsafeHTML } from "remix/component";
import type { LoadedRecording, LoadedSystem } from "../data.ts";
import type { Decision, RecordedEvent } from "../inspect.ts";
import { to } from "../links.ts";

export type Kind =
	| "command"
	| "event"
	| "aggregate"
	| "readmodel"
	| "process"
	| "personal"
	| "refusal"
	| "marker";

/** How a declared value stands in the store: the hatch it is drawn with. */
export type Standing = "clear" | "sealed" | "kept-apart" | "erased";

export const standings: ReadonlyArray<{
	readonly id: Standing | "archived";
	readonly label: string;
}> = [
	{ id: "clear", label: "personal, in the clear" },
	{ id: "sealed", label: "sealed" },
	{ id: "kept-apart", label: "kept apart" },
	{ id: "erased", label: "erased" },
	{ id: "archived", label: "archived" },
];

/** An arrow drawn, since a glyph's weight and height are the font's to choose. */
export const arrow = (): RemixNode => (
	<svg class="arrow" viewBox="0 0 14 8" aria-hidden="true">
		<path
			d="M0 4h12M9 1l3 3-3 3"
			fill="none"
			stroke="currentColor"
			stroke-width="1.2"
		/>
	</svg>
);

export const chip = (
	kind: Kind | "plain" | "warning" | "danger" | "success" | "quiet",
	text: RemixNode,
	href?: string,
): RemixNode => {
	const name =
		kind === "plain"
			? "chip"
			: kind === "warning" ||
				  kind === "danger" ||
				  kind === "success" ||
				  kind === "quiet"
				? `chip is-${kind}`
				: `chip k-${kind}`;

	return href === undefined ? (
		<span class={name}>{text}</span>
	) : (
		<a class={name} href={href}>
			{text}
		</a>
	);
};

/** What a decision was seen in, and how often: never an edge without a source. */
export const evidence = (
	decision: Pick<Decision, "evidence" | "count">,
): RemixNode => (
	<span class={`ev ev-${decision.evidence}`}>
		{decision.evidence === "recording"
			? `seen ×${decision.count}`
			: decision.evidence === "spec"
				? `spec ×${decision.count}`
				: "explored"}
	</span>
);

/** Decisions that reached the same outcome, told once with every source. */
export interface Outcome {
	readonly decision: Decision;
	readonly sources: ReadonlyArray<Decision>;
}

export const sameOutcomes = (
	decisions: ReadonlyArray<Decision>,
): ReadonlyArray<Outcome> => {
	const groups = new Map<string, Array<Decision>>();

	for (const decision of decisions) {
		const key = JSON.stringify([
			decision.aggregate,
			decision.command,
			decision.outcome,
		]);

		groups.set(key, [...(groups.get(key) ?? []), decision]);
	}

	return [...groups.values()].map((sources) => ({
		decision: sources[0] as Decision,
		sources: (["recording", "spec", "explored"] as const).flatMap((kind) => {
			const of = sources.filter((each) => each.evidence === kind);
			const first = of[0];

			return first === undefined
				? []
				: [{ ...first, count: of.reduce((all, each) => all + each.count, 0) }];
		}),
	}));
};

export const swatch = (hatch: string, tint?: string): RemixNode => (
	<i class={`sw h-${hatch}${tint === undefined ? "" : ` ${tint}`}`} />
);

/** The legend of states: the code every hatch on the page is read with. */
export const standingKeys = (): RemixNode => (
	<ul class="keys">
		{standings.map((each) => (
			<li class="key" key={each.id}>
				{swatch(each.id)}
				{each.label}
			</li>
		))}
	</ul>
);

const isMasked = (
	value: unknown,
): value is { masked: string; state: Standing } =>
	typeof value === "object" &&
	value !== null &&
	"masked" in value &&
	"state" in value &&
	typeof (value as { masked: unknown }).masked === "string";

export const masked = (value: {
	masked: string;
	state: Standing;
}): RemixNode => (
	<span class={`masked${value.state === "erased" ? " is-erased" : ""}`}>
		{swatch(value.state)}
		{value.masked === "undescribed"
			? "withheld · its source was not described"
			: `${value.masked} · ${value.state === "clear" ? "in the clear" : value.state}`}
	</span>
);

/** The states of the declared values a payload holds, strongest last. */
export const standingsIn = (value: unknown): ReadonlyArray<Standing> => {
	if (isMasked(value)) return [value.state];

	if (Array.isArray(value)) return value.flatMap(standingsIn);

	if (typeof value === "object" && value !== null) {
		return Object.values(value).flatMap(standingsIn);
	}

	return [];
};

/** The one hatch an event is drawn with in the core. */
export const hatchOf = (event: RecordedEvent): string | undefined => {
	if (event.archived === true) return "archived";

	const found = new Set(standingsIn(event.payload));

	if (found.has("erased") || (event.erased?.length ?? 0) > 0) return "erased";

	if (found.has("sealed")) return "sealed";

	if (found.has("kept-apart")) return "kept-apart";

	return found.has("clear") ? "clear" : undefined;
};

const scalar = (value: unknown): RemixNode =>
	typeof value === "string" ? JSON.stringify(value) : String(value);

const lines = (
	value: unknown,
	depth: number,
	changed: ReadonlySet<string>,
	path: string,
): Array<RemixNode> => {
	const pad = "  ".repeat(depth);

	if (typeof value !== "object" || value === null || isMasked(value)) {
		return [isMasked(value) ? masked(value) : scalar(value)];
	}

	const entries = Array.isArray(value)
		? value.map((each, index) => [String(index), each] as const)
		: Object.entries(value);

	return entries.flatMap(([key, each]) => {
		const at = path === "" ? key : `${path}.${key}`;

		const nested = typeof each === "object" && each !== null && !isMasked(each);

		return [
			<span class={changed.has(at) ? "changed" : undefined} key={at}>
				{pad}
				<span class="k">{Array.isArray(value) ? "- " : `${key}: `}</span>
				{nested ? null : lines(each, depth + 1, changed, at)}
			</span>,
			"\n",
			...(nested ? lines(each, depth + 1, changed, at) : []),
		];
	});
};

/**
 * A payload as its fields, one to a line. A masked value is drawn as its
 * category and its state, never as if it were the value.
 */
export const payload = (
	value: unknown,
	changed: ReadonlySet<string> = new Set(),
): RemixNode => <pre class="payload">{lines(value, 0, changed, "")}</pre>;

/** The keys whose values differ between two states, by path. */
export const changedPaths = (
	before: unknown,
	after: unknown,
	path = "",
): ReadonlyArray<string> => {
	if (
		typeof after !== "object" ||
		after === null ||
		typeof before !== "object" ||
		before === null
	) {
		return JSON.stringify(before) === JSON.stringify(after) ? [] : [path];
	}

	return Object.keys(after).flatMap((key) =>
		changedPaths(
			(before as Record<string, unknown>)[key],
			(after as Record<string, unknown>)[key],
			path === "" ? key : `${path}.${key}`,
		),
	);
};

/** The patterns a diagram's shapes are filled with; one copy per page. */
export const hatchDefs = (): RemixNode => (
	<svg width="0" height="0" aria-hidden="true" style="position:absolute">
		<defs>
			<pattern
				id="hatch-personal"
				width="5"
				height="5"
				patternUnits="userSpaceOnUse"
			>
				<rect width="5" height="5" fill="var(--k-event-fill)" />
				<circle cx="1.5" cy="1.5" r="0.8" fill="var(--k-personal-line)" />
			</pattern>
		</defs>
	</svg>
);

export interface DiagramOptions {
	/** The Mermaid text, drawn by Pele on the server. */
	readonly text: string;
	/** What the picture shows, for whoever cannot see it. */
	readonly label: string;
	readonly keys?: RemixNode | undefined;
}

/**
 * A diagram, drawn where the page is rendered: it is there before any script
 * runs, and a script only adds the zoom and the tracing of a node's edges.
 * Text Pele refuses is shown as the text it is, which is still the facts.
 */
export const diagram = (options: DiagramOptions): RemixNode => {
	let svg: string | undefined;

	try {
		svg = render(options.text).svg;
	} catch {
		svg = undefined;
	}

	return (
		<figure class="diagram" data-diagram="" style="margin:0">
			<div class="diagram-tools" role="group" aria-label="Zoom">
				<button type="button" data-zoom="out" aria-label="Zoom out">
					−
				</button>
				<button type="button" data-zoom="reset" aria-label="Actual size">
					1:1
				</button>
				<button type="button" data-zoom="in" aria-label="Zoom in">
					+
				</button>
			</div>
			{svg === undefined ? (
				<pre class="payload" style="padding:var(--sp-5)">
					{options.text}
				</pre>
			) : (
				<div
					class="diagram-view"
					role="img"
					aria-label={options.label}
					innerHTML={unsafeHTML(svg)}
				/>
			)}
			{options.keys === undefined ? null : (
				<figcaption class="diagram-key only-narrow">{options.keys}</figcaption>
			)}
		</figure>
	);
};

export const kindKeys = (
	kinds: ReadonlyArray<readonly [Kind, string]>,
): RemixNode => (
	<ul class="keys">
		{kinds.map(([kind, label]) => (
			<li class="key" key={kind}>
				<i
					class="sw"
					style={`background-color:var(--k-${kind}-fill);border-color:var(--k-${kind}-line)`}
				/>
				{label}
			</li>
		))}
	</ul>
);

/** The series each aggregate type is drawn in, by order of first appearance. */
export const seriesOf = (
	recording: LoadedRecording,
): ReadonlyMap<string, number> => {
	const order = new Map<string, number>();

	for (const event of recording.events) {
		if (event.aggregateType.startsWith("$")) continue;

		if (!order.has(event.aggregateType)) {
			order.set(event.aggregateType, (order.size % 6) + 1);
		}
	}

	return order;
};

type Layer =
	| { readonly kind: "event"; readonly event: RecordedEvent }
	| { readonly kind: "gap"; readonly position: number }
	| {
			readonly kind: "bed";
			readonly what: "refusal" | "deleted" | "untold";
			readonly title: string;
	  };

/**
 * The log from its first position to its last, as what lies there: an event,
 * the void a deleted event left, or a bed for what stored nothing — a
 * refusal, a stream's deletion — where it happened. A recording of part of
 * a log does not say what lies at a position it leaves out, and a log may
 * hold far more of those than a page can draw: each run of them is one bed.
 */
const layersOf = (recording: LoadedRecording): ReadonlyArray<Layer> => {
	const layers: Array<Layer> = [];
	const part = recording.recording.scope !== undefined;
	let next = 1;

	const skip = (to: number) => {
		if (part && next < to) {
			layers.push({
				kind: "bed",
				what: "untold",
				title:
					to - next === 1
						? `${next} is not part of this recording`
						: `${next} to ${to - 1} are not part of this recording`,
			});

			next = to;
		}

		for (; next < to; next++) {
			layers.push({ kind: "gap", position: next });
		}
	};

	// A bed lies under the event told before it. Entries are in order of
	// time, which the positions of a store several write to need not follow:
	// the strata are walked by position, and a bed keeps to its event.
	const beds = new Map<number, Array<Layer>>();
	let under = 0;

	const lay = (bed: Layer) => {
		beds.set(under, [...(beds.get(under) ?? []), bed]);
	};

	for (const entry of recording.recording.entries) {
		if (entry.kind === "event") under = entry.position;

		if (entry.kind === "dispatch" && entry.outcome.status === "refused") {
			lay({
				kind: "bed",
				what: "refusal",
				title: `${entry.command} refused: ${entry.outcome.error}`,
			});
		}

		if (entry.kind === "lifecycle" && entry.op === "tombstone") {
			lay({
				kind: "bed",
				what: "deleted",
				title: `${entry.aggregateType}/${entry.aggregateId} deleted`,
			});
		}
	}

	layers.push(...(beds.get(0) ?? []));

	for (const event of recording.events) {
		skip(event.position);

		layers.push({ kind: "event", event }, ...(beds.get(event.position) ?? []));
		next = event.position + 1;
	}

	skip(recording.tip + 1);

	return layers;
};

/**
 * The core: the whole log as strata on a depth scale, one per position,
 * tinted by its aggregate and hatched by the state of what it holds. A
 * position whose event was deleted is the void it left; a refusal or a
 * deletion is a thin bed where it happened; a seal brackets what it covers.
 * Every stratum is a link to its row, so the core works with scripts off.
 */
export const core = (
	system: LoadedSystem,
	recording: LoadedRecording,
): RemixNode => {
	const series = seriesOf(recording);
	const layers = layersOf(recording);
	const first = recording.events.at(0)?.position ?? 1;
	const last = recording.events.at(-1)?.position ?? recording.tip;
	const part = recording.recording.scope !== undefined;

	// Part of a log is drawn from its first event to its last, not from 1.
	const top = part ? first : 1;
	const bottom = part ? last : recording.tip;
	const step = Math.max(1, Math.ceil((bottom - top + 1) / 6 / 5) * 5);

	const sealed = (position: number): boolean =>
		recording.integrity.some(
			(entry) =>
				entry.op === "seal" &&
				position >= (entry.from ?? entry.through) &&
				position <= entry.through,
		);

	const tick = (position: number): string | undefined =>
		position === top || position === bottom || position % step === 0
			? String(position)
			: undefined;

	return (
		<nav class="core" aria-label="The log, as a core" data-core="">
			<div class="label">Core</div>
			<ol class="strata">
				{layers.map((layer, index) => {
					if (layer.kind === "bed") {
						return (
							<li
								key={index}
								class={`bed bed-${layer.what}`}
								title={layer.title}
							/>
						);
					}

					if (layer.kind === "gap") {
						return (
							<li
								key={index}
								class={sealed(layer.position) ? "is-sealed" : undefined}
								data-tick={tick(layer.position)}
							>
								<span
									class="gap h-erased"
									title={`${layer.position} · the event here was deleted`}
								/>
							</li>
						);
					}

					const { event } = layer;
					const marker = event.aggregateType.startsWith("$");
					const hatch = hatchOf(event);

					return (
						<li
							key={index}
							class={sealed(event.position) ? "is-sealed" : undefined}
							data-tick={tick(event.position)}
						>
							<a
								class={
									marker
										? "is-marker"
										: `s-${series.get(event.aggregateType) ?? 1}${hatch === undefined ? "" : ` h-${hatch}`}`
								}
								data-position={event.position}
								href={to.event(system.slug, recording.slug, event.position)}
								title={`${event.position} · ${event.aggregateType}/${event.aggregateId} · ${event.type}`}
							>
								<span class="sr">
									{event.position} {event.type}
								</span>
							</a>
						</li>
					);
				})}
			</ol>
			<div class="core-foot">
				{part
					? `${recording.events.length} events, positions ${top} to ${bottom} of ${recording.tip}`
					: `${recording.events.length} events, positions 1 to ${recording.tip}`}
			</div>
		</nav>
	);
};

/** What started an event: a command by its name, an event by its id. */
export const cause = (
	system: LoadedSystem,
	id: string | null,
	href?: string,
): RemixNode => {
	if (id === null || id === "") return null;

	if (system.description.commands.some((command) => command.type === id)) {
		return chip("command", id, href);
	}

	const text = id.length > 12 ? id.slice(0, 8) : id;

	return href === undefined ? (
		<span class="mono dim">{text}</span>
	) : (
		<a class="mono" href={href}>
			{text}
		</a>
	);
};

/** A table inside its scrolling region, named by its caption. */
export const table = (
	id: string,
	caption: string,
	head: ReadonlyArray<RemixNode>,
	rows: RemixNode,
	variant = "",
): RemixNode => (
	<div class="tbl-wrap" tabIndex={0} role="region" aria-labelledby={id}>
		<table class={`tbl ${variant}`}>
			<caption id={id}>{caption}</caption>
			<thead>
				<tr>
					{head.map((cell, index) => (
						<th scope="col" key={index}>
							{cell}
						</th>
					))}
				</tr>
			</thead>
			<tbody>{rows}</tbody>
		</table>
	</div>
);

export const empty = (title: string, body: RemixNode): RemixNode => (
	<div class="empty">
		<h3>{title}</h3>
		<p>{body}</p>
	</div>
);
