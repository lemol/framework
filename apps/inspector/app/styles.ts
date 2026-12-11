/**
 * The app's own stylesheet, served at `/inspector.css`. The theme's
 * primitives arrive from `ThemeStyle`; what is declared here is this app's
 * alone: the legend, the hatches, the core and the layouts.
 *
 * Unlayered on purpose. The token sheet declares `@layer rmx-reset, base,
 * rmx`, and an unlayered rule beats every layer, so nothing here competes
 * with a component's own block: it styles what the components do not draw.
 */

/** One hue per kind of thing, as a survey sheet's legend has one per rock. */
const kinds = {
	command: 250,
	event: 68,
	aggregate: 98,
	readmodel: 152,
	process: 305,
	personal: 352,
	refusal: 30,
	marker: 228,
} as const;

/**
 * The strata of a core. Every stratum is an event, so every series is the
 * event's hue: an aggregate type is told apart by depth of tint, light then
 * dark, and never by a hue the legend gives to another kind.
 */
const series = [
	[0.82, 0.48],
	[0.68, 0.38],
	[0.9, 0.56],
	[0.6, 0.32],
	[0.75, 0.43],
	[0.94, 0.62],
] as const;

const legend = [
	...Object.entries(kinds).map(([kind, hue]) => {
		const chroma = kind === "marker" ? 0.03 : 0.085;

		return `
	--k-${kind}-fill: light-dark(oklch(0.905 ${chroma} ${hue}), oklch(0.34 ${chroma} ${hue}));
	--k-${kind}-line: light-dark(oklch(0.53 ${chroma + 0.045} ${hue}), oklch(0.7 ${chroma + 0.04} ${hue}));
	--k-${kind}-ink: light-dark(oklch(0.33 ${chroma + 0.015} ${hue}), oklch(0.89 ${chroma} ${hue}));`;
	}),
	...series.map(
		([light, dark], index) => `
	--series-${index + 1}: light-dark(oklch(${light} 0.1 ${kinds.event}), oklch(${dark} 0.09 ${kinds.event}));`,
	),
].join("");

export const inspectorCss = `
@font-face { font-family: "Archivo"; font-style: normal; font-weight: 400 700; font-display: swap; src: url("/fonts/archivo-latin.woff2") format("woff2"); unicode-range: U+0000-00FF, U+0131, U+0152-0153, U+02BB-02BC, U+02C6, U+02DA, U+02DC, U+0304, U+0308, U+0329, U+2000-206F, U+20AC, U+2122, U+2191, U+2193, U+2212, U+2215, U+FEFF, U+FFFD; }
@font-face { font-family: "Archivo"; font-style: normal; font-weight: 400 700; font-display: swap; src: url("/fonts/archivo-latin-ext.woff2") format("woff2"); unicode-range: U+0100-02BA, U+02BD-02C5, U+02C7-02CC, U+02CE-02D7, U+02DD-02FF, U+1D00-1DBF, U+1E00-1E9F, U+1EF2-1EFF, U+2020, U+20A0-20AB, U+20AD-20C4, U+2113, U+2C60-2C7F, U+A720-A7FF; }
@font-face { font-family: "Archivo Narrow"; font-style: normal; font-weight: 500 600; font-display: swap; src: url("/fonts/archivo-narrow-latin.woff2") format("woff2"); unicode-range: U+0000-00FF, U+0131, U+0152-0153, U+02BB-02BC, U+02C6, U+02DA, U+02DC, U+0304, U+0308, U+0329, U+2000-206F, U+20AC, U+2122, U+2191, U+2193, U+2212, U+2215, U+FEFF, U+FFFD; }
@font-face { font-family: "Archivo Narrow"; font-style: normal; font-weight: 500 600; font-display: swap; src: url("/fonts/archivo-narrow-latin-ext.woff2") format("woff2"); unicode-range: U+0100-02BA, U+02BD-02C5, U+02C7-02CC, U+02CE-02D7, U+02DD-02FF, U+1D00-1DBF, U+1E00-1E9F, U+1EF2-1EFF, U+2020, U+20A0-20AB, U+20AD-20C4, U+2113, U+2C60-2C7F, U+A720-A7FF; }

:root {${legend}
	--narrow: "Archivo Narrow", "Archivo", ui-sans-serif, system-ui, sans-serif;
	--rail: light-dark(oklch(0.275 0.046 216), oklch(0.245 0.042 216));
	--rail-ink: oklch(0.945 0.014 205);
	--rail-muted: oklch(0.78 0.03 210);
	--rail-line: oklch(1 0 0 / 0.13);
	--rail-current: oklch(1 0 0 / 0.11);
	--hatch: color-mix(in oklch, var(--ink) 62%, transparent);
	--rail-w: 15.5rem;
	scrollbar-color: var(--hairline-strong) transparent;
	accent-color: var(--accent);
}

@media (prefers-reduced-motion: no-preference) {
	@view-transition { navigation: auto; }
}

::view-transition-old(root), ::view-transition-new(root) { animation-duration: 160ms; }

html { background: var(--canvas); }

body {
	margin: 0;
	font-family: var(--font-sans);
	font-size: var(--fs-md);
	line-height: var(--lh-base);
	color: var(--ink);
	background: var(--canvas);
	font-variant-numeric: tabular-nums;
	-webkit-font-smoothing: antialiased;
	text-rendering: optimizeLegibility;
}

::selection { background: color-mix(in oklab, var(--ink) 18%, transparent); color: var(--ink); }

a { color: var(--link); text-decoration-thickness: 1px; text-underline-offset: 0.18em; }
a:hover { color: var(--link-hover); }

code, kbd, samp, pre, .mono { font-family: var(--font-mono); font-size: 0.92em; }

h1, h2, h3, h4 { margin: 0; text-wrap: balance; }

p { margin: 0; text-wrap: pretty; }

/* ---------- shell ---------- */

.shell { display: grid; grid-template-columns: var(--rail-w) minmax(0, 1fr); min-block-size: 100dvh; }

.skip { position: absolute; inset-block-start: var(--sp-2); inset-inline-start: var(--sp-2); z-index: 5; padding: var(--sp-2) var(--sp-3); background: var(--surface-raised); color: var(--ink); border-radius: var(--r-md); clip-path: inset(50%); }
.skip:focus-visible { clip-path: none; }

.rail {
	position: sticky; inset-block-start: 0; block-size: 100dvh; overflow-y: auto;
	display: flex; flex-direction: column;
	background: var(--rail); color: var(--rail-ink);
	scrollbar-color: var(--rail-line) transparent;
	view-transition-name: rail;
}
.rail a { color: inherit; text-decoration: none; }
.rail :focus-visible { outline-color: var(--rail-ink); }

.brand { display: flex; align-items: center; gap: var(--sp-3); padding: var(--sp-5) var(--sp-5) var(--sp-4); }
.brand-name { font-size: var(--fs-lg); font-weight: var(--fw-semibold); letter-spacing: var(--tr-tight); }
.brand-mark { flex: none; inline-size: 18px; block-size: 26px; display: grid; grid-template-rows: 5fr 3fr 6fr 2fr 4fr; border: 1px solid var(--rail-ink); }
.brand-mark i { display: block; border-block-end: 1px solid var(--rail-ink); --hatch: var(--rail-ink); }
.brand-mark i:last-child { border: 0; }

.rail-group { padding: var(--sp-3) var(--sp-3) var(--sp-2); border-block-start: 1px solid var(--rail-line); }
.rail-title { margin: 0; padding: var(--sp-1) var(--sp-2) var(--sp-2); font: var(--fw-medium) var(--fs-2xs) / 1.2 var(--narrow); letter-spacing: var(--tr-wider); text-transform: uppercase; color: var(--rail-muted); }
.rail-title b { display: block; margin-block-start: 3px; font: var(--fw-semibold) var(--fs-md) / 1.25 var(--font-sans); letter-spacing: 0; text-transform: none; color: var(--rail-ink); }
.rail-list { list-style: none; margin: 0; padding: 0; display: grid; gap: 1px; }
.rail-list a { display: flex; align-items: center; gap: var(--sp-2); min-block-size: 30px; padding: 0 var(--sp-2); border-radius: var(--r-md); font-size: var(--fs-sm); color: var(--rail-muted); transition: background-color var(--dur-fast) var(--ease-out-quad), color var(--dur-fast) var(--ease-out-quad); }
.rail-list a:hover { background: var(--rail-current); color: var(--rail-ink); }
.rail-list a[aria-current="page"] { background: var(--rail-ink); color: var(--rail); font-weight: var(--fw-semibold); }
.rail-list a[aria-current="true"] { color: var(--rail-ink); font-weight: var(--fw-semibold); }
.rail-list a[aria-current="true"]::after { content: ""; margin-inline-start: auto; inline-size: 6px; block-size: 6px; background: var(--rail-ink); }
.rail-list .count { margin-inline-start: auto; font-size: var(--fs-2xs); }
.rail-sub { margin: 0 0 var(--sp-1) var(--sp-3); padding-inline-start: var(--sp-2); border-inline-start: 1px solid var(--rail-line); }

.rail-foot { margin-block-start: auto; padding: var(--sp-3) var(--sp-5) var(--sp-4); border-block-start: 1px solid var(--rail-line); display: grid; gap: var(--sp-3); }
.rail-foot .key { --hatch: var(--rail-ink); color: var(--rail-muted); }
.rail-foot .sw { border-color: var(--rail-muted); background-color: transparent; }
.rail-foot .sw.is-kind { border-width: 0; }
.rail-foot button { justify-self: start; }
.sheet-key { display: grid; grid-template-columns: 1fr 1fr; gap: 5px var(--sp-3); margin: 0; padding: 0; list-style: none; }
.sheet-key + .sheet-key { padding-block-start: var(--sp-3); border-block-start: 1px solid var(--rail-line); grid-template-columns: 1fr; }

.main { min-inline-size: 0; display: flex; flex-direction: column; }

.page-head {
	display: flex; flex-wrap: wrap; align-items: end; justify-content: space-between; gap: var(--sp-4) var(--sp-8);
	padding: var(--sp-6) var(--sp-8) var(--sp-5);
	border-block-end: 2px solid var(--ink);
	background: var(--surface);
}
.crumbs { display: flex; flex-wrap: wrap; gap: var(--sp-2); margin: 0 0 var(--sp-2); padding: 0; list-style: none; font: var(--fw-medium) var(--fs-xs) / 1.2 var(--narrow); letter-spacing: var(--tr-wide); color: var(--ink-subtle); }
.crumbs li + li::before { content: "/"; margin-inline-end: var(--sp-2); color: var(--hairline-strong); }
.crumbs a { color: inherit; text-decoration: none; }
.crumbs a:hover { color: var(--ink); text-decoration: underline; }
.page-head h1 { font-size: var(--fs-3xl); font-weight: var(--fw-semibold); line-height: var(--lh-tight); letter-spacing: var(--tr-tight); }
.lede { margin-block-start: var(--sp-2); max-inline-size: 68ch; color: var(--ink-muted); }

.standing { display: flex; flex-wrap: wrap; gap: var(--sp-2); align-items: center; }

/* A system read while it runs: ink, not a legend hue, since it is no kind. */
.live-dot { flex: none; inline-size: 7px; block-size: 7px; border-radius: 50%; background: currentColor; }
.live { display: inline-flex; align-items: center; gap: 6px; min-block-size: 24px; padding: 0 var(--sp-2); border: 1px solid var(--ink); border-radius: var(--r-sm); background: var(--ink); color: var(--canvas); font: var(--fw-semibold) var(--fs-xs) / 1 var(--narrow); letter-spacing: 0.02em; cursor: pointer; }
.live[hidden] { display: none; }
.live[aria-pressed="false"], .live[data-reachable="no"] { background: transparent; color: var(--ink); }
.live[aria-pressed="false"] .live-dot, .live[data-reachable="no"] .live-dot { background: transparent; box-shadow: inset 0 0 0 1.5px currentColor; }
.live:focus-visible { outline: 2px solid var(--focus); outline-offset: 2px; }
.live-tag { display: inline-flex; align-items: center; gap: 6px; margin-inline-start: var(--sp-2); font: var(--fw-medium) var(--fs-xs) / 1 var(--narrow); color: var(--ink-muted); vertical-align: middle; }
.rail-list a .live-dot { margin-inline-start: 2px; }
.rail-list a .live-dot[title="unreachable"] { background: transparent; box-shadow: inset 0 0 0 1.5px currentColor; }
.tbl tr.is-new > :first-child { box-shadow: inset 2px 0 0 var(--ink); }

@media (prefers-reduced-motion: no-preference) {
	.live[aria-pressed="true"]:not([data-reachable="no"]) .live-dot, .rail-list a .live-dot[title="running"], .live-tag .live-dot { animation: live-beat 2.4s var(--ease-out-quad) infinite; }
	.tbl tr.is-new > * { animation: new-row 1.8s var(--ease-out-quad); }
}

@keyframes live-beat { 0%, 60%, 100% { opacity: 1; } 30% { opacity: 0.35; } }
@keyframes new-row { from { background-color: color-mix(in oklab, var(--ink) 14%, transparent); } }

.body { padding: var(--sp-6) var(--sp-8) var(--sp-16); display: grid; gap: var(--sp-10); align-content: start; }
.body > section { display: grid; gap: var(--sp-4); min-inline-size: 0; }
.body h2 { font-size: var(--fs-xl); font-weight: var(--fw-semibold); letter-spacing: var(--tr-tight); }
.body h3 { font-size: var(--fs-lg); font-weight: var(--fw-semibold); }
.sec-head { display: flex; flex-wrap: wrap; align-items: baseline; justify-content: space-between; gap: var(--sp-2) var(--sp-6); padding-block-end: var(--sp-2); border-block-end: 2px solid var(--ink); }
.sec-head p { color: var(--ink-muted); font-size: var(--fs-sm); max-inline-size: 70ch; }
.note { color: var(--ink-muted); font-size: var(--fs-sm); max-inline-size: 72ch; }

/* ---------- small parts ---------- */

.label { font: var(--fw-medium) var(--fs-2xs) / 1.2 var(--narrow); letter-spacing: var(--tr-wider); text-transform: uppercase; color: var(--ink-subtle); }

.chip {
	display: inline-flex; align-items: center; gap: 6px; min-block-size: 20px; padding: 0 7px;
	border: 1px solid var(--hairline-strong); border-radius: var(--r-sm);
	font: var(--fw-medium) var(--fs-xs) / 1 var(--narrow); letter-spacing: var(--tr-wide); white-space: nowrap;
	color: var(--ink-muted); background: var(--surface);
}
a.chip { text-decoration: none; }
a.chip:hover { border-color: var(--ink); color: var(--ink); }
.chip.k-command { background: var(--k-command-fill); border-color: var(--k-command-line); color: var(--k-command-ink); }
.chip.k-event { background: var(--k-event-fill); border-color: var(--k-event-line); color: var(--k-event-ink); }
.chip.k-aggregate { background: var(--k-aggregate-fill); border-color: var(--k-aggregate-line); color: var(--k-aggregate-ink); }
.chip.k-readmodel { background: var(--k-readmodel-fill); border-color: var(--k-readmodel-line); color: var(--k-readmodel-ink); }
.chip.k-process { background: var(--k-process-fill); border-color: var(--k-process-line); color: var(--k-process-ink); }
.chip.k-personal { background: var(--k-personal-fill); border-color: var(--k-personal-line); color: var(--k-personal-ink); }
.chip.k-refusal { background: var(--k-refusal-fill); border-color: var(--k-refusal-line); color: var(--k-refusal-ink); }
.chip.k-marker { background: var(--k-marker-fill); border-color: var(--k-marker-line); color: var(--k-marker-ink); }
.chip.is-warning { background: var(--warning-subtle); border-color: var(--warning-border); color: var(--warning); }
.chip.is-danger { background: var(--danger-subtle); border-color: var(--danger-border); color: var(--danger); }
.chip.is-success { background: var(--success-subtle); border-color: var(--success-border); color: var(--success); }
.chip.is-quiet { border-style: dashed; }

/* Evidence: what was only explored is dashed, what a spec states is ruled, what a run did is filled. */
.ev { display: inline-flex; align-items: center; gap: 4px; padding: 1px 6px; border-radius: var(--r-sm); font: var(--fw-medium) var(--fs-2xs) / 1.4 var(--narrow); letter-spacing: var(--tr-wide); white-space: nowrap; }
.ev-explored { border: 1px dashed var(--hairline-strong); color: var(--ink-subtle); }
.ev-spec { border: 1px solid var(--ink-muted); color: var(--ink-muted); }
.ev-recording { border: 1px solid var(--ink); background: var(--ink); color: var(--canvas); }

.sw { flex: none; display: inline-block; inline-size: 11px; block-size: 11px; border: 1px solid var(--hatch); background-color: var(--surface); }
.key { display: inline-flex; align-items: center; gap: 6px; font: var(--fw-medium) var(--fs-xs) / 1.2 var(--narrow); letter-spacing: var(--tr-wide); }
.keys { display: flex; flex-wrap: wrap; gap: var(--sp-2) var(--sp-4); margin: 0; padding: 0; list-style: none; }

.h-clear { background-image: radial-gradient(circle at 1.5px 1.5px, var(--hatch) 0.75px, transparent 0.95px); background-size: 4px 4px; }
.h-sealed { background-image: repeating-linear-gradient(45deg, var(--hatch) 0 1px, transparent 1px 4px), repeating-linear-gradient(-45deg, var(--hatch) 0 1px, transparent 1px 4px); }
.h-kept-apart { background-image: repeating-linear-gradient(45deg, var(--hatch) 0 1px, transparent 1px 4px); }
.h-erased { background-color: transparent !important; background-image: none; border-style: dashed; }
.h-archived { background-image: repeating-linear-gradient(0deg, var(--hatch) 0 1px, transparent 1px 3px); }

.masked { display: inline-flex; align-items: center; gap: 5px; padding: 0 5px; border: 1px solid var(--k-personal-line); border-radius: var(--r-sm); background: var(--k-personal-fill); color: var(--k-personal-ink); font: var(--fw-medium) var(--fs-xs) / 1.5 var(--narrow); letter-spacing: var(--tr-wide); white-space: nowrap; }
.masked.is-erased { background: transparent; border-style: dashed; color: var(--ink-subtle); }
.masked .sw { inline-size: 9px; block-size: 9px; background-color: transparent; border: 0; }

.sr { position: absolute; inline-size: 1px; block-size: 1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; }
@media (width >= 52rem) { .only-narrow { display: none !important; } }
.tbl th.group { inline-size: 17rem; vertical-align: top; border-inline-end: 1px solid var(--hairline); background: var(--surface); }
.tbl tr.starts > * { border-block-start: 1px solid var(--ink-subtle); }
.tbl tbody tr.starts:first-child > * { border-block-start: 0; }

.arrow { flex: none; inline-size: 14px; block-size: 8px; vertical-align: middle; color: var(--ink-subtle); }

/* ---------- tables ---------- */

.tbl-wrap { overflow: auto; max-inline-size: 100%; border: 1px solid var(--hairline); background: var(--surface); container-type: inline-size; }
.tbl-wrap:focus-visible { outline: var(--focus-ring); outline-offset: var(--focus-ring-offset); }
.tbl { inline-size: 100%; border-collapse: separate; border-spacing: 0; font-size: var(--fs-sm); }
.tbl caption { caption-side: top; text-align: start; padding: var(--sp-2) var(--sp-3); font: var(--fw-medium) var(--fs-xs) / 1.3 var(--narrow); letter-spacing: var(--tr-wide); color: var(--ink-subtle); border-block-end: 1px solid var(--hairline); }
.tbl th, .tbl td { padding: var(--row-pad-y) var(--sp-3); text-align: start; vertical-align: top; border-block-end: 1px solid var(--hairline); }
.tbl thead th { position: sticky; inset-block-start: 0; z-index: 1; background: var(--surface); font: var(--fw-semibold) var(--fs-2xs) / 1.3 var(--narrow); letter-spacing: var(--tr-wider); text-transform: uppercase; color: var(--ink-muted); white-space: nowrap; border-block-end: 1px solid var(--ink); }
.tbl tbody th { font-weight: var(--fw-medium); }
.tbl tbody tr:last-child > * { border-block-end: 0; }
.tbl tbody tr:hover > * { background: var(--surface-hover); }
.tbl tr:target > *, .tbl tr.is-on > * { background: color-mix(in oklab, var(--ink) 9%, transparent); }
.tbl .num { text-align: end; font-family: var(--font-mono); font-size: var(--fs-xs); white-space: nowrap; color: var(--ink-muted); }
.tbl .tight { inline-size: 1%; white-space: nowrap; }
.tbl .dim { color: var(--ink-subtle); }
.tbl tr.is-quiet > * { color: var(--ink-subtle); }
.tbl tr.is-refused > * { background: color-mix(in oklch, var(--k-refusal-fill) 45%, transparent); }
.tbl tr.is-op > * { background: color-mix(in oklch, var(--k-personal-fill) 38%, transparent); }
.tbl tr.is-seal > * { background: color-mix(in oklch, var(--k-marker-fill) 55%, transparent); }
.cell-stack { display: flex; flex-wrap: wrap; gap: 4px 6px; align-items: center; }
.cell-stack.col { flex-direction: column; align-items: start; }

@container (width < 34rem) {
	.tbl.stacks, .tbl.stacks tbody, .tbl.stacks tr, .tbl.stacks th, .tbl.stacks td { display: block; }
	.tbl.stacks thead { display: none; }
	.tbl.stacks caption { display: block; }
	.tbl.stacks.flow tr { display: flex; flex-wrap: wrap; align-items: baseline; gap: 4px var(--sp-3); padding: var(--sp-2) var(--sp-3); }
	.tbl.stacks.flow td { padding: 0; }
	.tbl.stacks.flow td[data-label]::before { content: none; }
	.tbl.stacks.flow td.wide { flex-basis: 100%; }
	.tbl.stacks.flow td:empty { display: none; }
	.tbl.stacks tr { padding-block: var(--sp-2); border-block-end: 1px solid var(--hairline-strong); }
	.tbl.stacks th, .tbl.stacks td { border: 0; padding-block: 2px; inline-size: auto; }
	.tbl.stacks td[data-label]::before { content: attr(data-label) ": "; font: var(--fw-medium) var(--fs-2xs) / 1.3 var(--narrow); letter-spacing: var(--tr-wider); text-transform: uppercase; color: var(--ink-subtle); }
}

.payload { margin: 0; font-family: var(--font-mono); font-size: var(--fs-xs); line-height: 1.6; white-space: pre-wrap; overflow-wrap: anywhere; }
.payload .k { color: var(--ink-subtle); }
.payload .changed { --mark: color-mix(in oklab, var(--ink) 11%, transparent); background: var(--mark); box-shadow: -4px 0 0 var(--mark), 4px 0 0 var(--mark); }

/* The title block: what the sheet holds, in one ruled line under its head. */
.facts { display: flex; flex-wrap: wrap; gap: 0; margin: calc(var(--sp-6) * -1) calc(var(--sp-8) * -1) 0; padding: 0 var(--sp-8); border-block-end: 1px solid var(--hairline); background: var(--surface); }
.facts > div { display: flex; align-items: baseline; gap: var(--sp-2); padding: var(--sp-2) var(--sp-5) var(--sp-2) 0; margin-inline-end: var(--sp-5); border-inline-end: 1px solid var(--hairline); min-block-size: 36px; }
.facts > div:last-child { border-inline-end: 0; }
.facts dt { font: var(--fw-medium) var(--fs-2xs) / 1.2 var(--narrow); letter-spacing: var(--tr-wider); text-transform: uppercase; color: var(--ink-subtle); }
.facts dd { display: flex; align-items: baseline; gap: var(--sp-2); margin: 0; font-size: var(--fs-md); font-weight: var(--fw-semibold); }
.facts dd small { font-size: var(--fs-xs); font-weight: var(--fw-regular); color: var(--ink-muted); }

/* ---------- diagrams ---------- */

.split { display: grid; grid-template-columns: minmax(0, 3fr) minmax(19rem, 2fr); gap: var(--sp-5); align-items: start; }
@media (width < 76rem) { .split { grid-template-columns: minmax(0, 1fr); } }

.diagram { position: relative; border: 1px solid var(--hairline); background: var(--surface); overflow: hidden; }
.diagram-view { overflow: auto; padding: var(--sp-5); min-block-size: 12rem; display: flex; touch-action: pan-x pan-y; }
/* The renderer writes max-width on the picture itself, which would shrink it
   to its frame; a diagram keeps its size and scrolls in its own. */
.diagram-view > svg { display: block; flex: none; margin: auto; max-width: none !important; }
.diagram[data-pans] .diagram-view { cursor: grab; }
.diagram-tools { position: absolute; inset-block-start: var(--sp-2); inset-inline-end: var(--sp-2); display: none; gap: 1px; background: var(--hairline-strong); border: 1px solid var(--hairline-strong); border-radius: var(--r-md); overflow: hidden; }
.js .diagram-tools { display: flex; }
.diagram-tools button { inline-size: 28px; block-size: 26px; display: grid; place-items: center; border: 0; background: var(--surface-raised); color: var(--ink); font: var(--fw-semibold) var(--fs-md) / 1 var(--font-sans); cursor: pointer; }
.diagram-tools button:hover { background: var(--surface-hover); }
.diagram-tools button:active { background: var(--surface-active); }
.diagram-key { display: flex; flex-wrap: wrap; gap: var(--sp-2) var(--sp-4); padding: var(--sp-2) var(--sp-4); border-block-start: 1px solid var(--hairline); background: var(--canvas); }

svg.pele {
	--pele-bg: var(--surface); --pele-fg: var(--ink); --pele-muted: var(--ink-muted); --pele-line: var(--ink-muted);
	--pele-surface: var(--surface-raised); --pele-surface-alt: var(--canvas); --pele-border: var(--hairline-strong);
	--pele-accent: var(--accent); --pele-radius: 2px; --pele-font: var(--font-sans); --pele-font-mono: var(--font-mono);
	--pele-heading-weight: 600;
}
svg.pele .pele-label { font-size: 13.5px; font-weight: 500; }
svg.pele .pele-cluster > rect { fill: var(--canvas); fill-opacity: 1; stroke: var(--hairline-strong); stroke-dasharray: 2 3; }
svg.pele .pele-cluster-label { font: 600 11px var(--narrow); letter-spacing: 0.07em; text-transform: uppercase; fill: var(--ink-subtle); }
svg.pele .pele-edge-label text { font: 500 11px var(--narrow); letter-spacing: 0.03em; fill: var(--ink-muted); }
svg.pele .pele-edge-label rect { fill: var(--surface); }
svg.pele .pele-node { transition: opacity var(--dur-fast) var(--ease-out-quad); }
svg.pele .pele-edge { transition: opacity var(--dur-fast) var(--ease-out-quad); }
svg.pele [data-id^="c_"] > :is(rect, path, polygon) { fill: var(--k-command-fill); stroke: var(--k-command-line); }
svg.pele [data-id^="e_"] > :is(rect, path, polygon) { fill: var(--k-event-fill); stroke: var(--k-event-line); }
svg.pele [data-id^="p_"] > :is(rect, path, polygon, ellipse) { fill: var(--k-readmodel-fill); stroke: var(--k-readmodel-line); }
svg.pele [data-id^="m_"] > :is(rect, path, polygon) { fill: var(--k-process-fill); stroke: var(--k-process-line); }
svg.pele [data-id^="f_"] > :is(rect, path, polygon) { fill: var(--k-personal-fill); stroke: var(--k-personal-line); }
svg.pele [data-id^="x_"] > :is(rect, path, polygon) { fill: var(--surface-raised); stroke: var(--ink-muted); }
svg.pele [data-id^="s_"] > :is(rect, path, polygon) { fill: var(--k-aggregate-fill); stroke: var(--k-aggregate-line); }
svg.pele .personal > :is(rect, path, polygon) { fill: url(#hatch-personal); stroke: var(--k-personal-line); stroke-width: 1.5; }
svg.pele .pele-label i, svg.pele .pele-label tspan[font-style="italic"] { fill: var(--k-personal-ink); }
svg.pele .pele-em-command > rect + rect { fill: var(--k-command-fill); fill-opacity: 1; stroke: var(--k-command-line); }
svg.pele .pele-em-event > rect + rect { fill: var(--k-event-fill); fill-opacity: 1; stroke: var(--k-event-line); }
svg.pele .pele-em-readmodel > rect + rect, svg.pele .pele-em-rmo > rect + rect { fill: var(--k-readmodel-fill); fill-opacity: 1; stroke: var(--k-readmodel-line); }
svg.pele .pele-em-processor > rect + rect, svg.pele .pele-em-pcr > rect + rect { fill: var(--k-process-fill); fill-opacity: 1; stroke: var(--k-process-line); }
svg.pele .pele-em-lane > rect { fill: var(--canvas); }
svg.pele-sequence .pele-actor:not([data-id="caller"]) > rect { fill: var(--k-aggregate-fill); stroke: var(--k-aggregate-line); }
svg.pele-sequence .pele-note > :is(rect, path, polygon) { fill: var(--k-event-fill); stroke: var(--k-event-line); }
svg.pele-sequence .pele-message path { stroke: var(--k-command-line); }
svg.pele-sequence .pele-edge-label text { fill: var(--k-command-ink); }
.diagram[data-focus] svg.pele :is(.pele-node, .pele-edge, .pele-edge-label):not(.is-lit) { opacity: 0.22; }
.js svg.pele .pele-node { cursor: pointer; }
svg.pele .pele-node.is-picked > :is(rect, path, polygon) { stroke: var(--ink); stroke-width: 2; }

/* ---------- the core ---------- */

.cored { display: grid; grid-template-columns: 5.25rem minmax(0, 1fr); gap: var(--sp-6); align-items: start; }

.core { position: sticky; inset-block-start: var(--sp-4); max-block-size: calc(100dvh - 17rem); display: flex; flex-direction: column; gap: var(--sp-2); padding-inline: 1.6rem 0.7rem; }
.strata { flex: 0 1 auto; min-block-size: 0; display: flex; flex-direction: column; margin: 0; padding: 0; list-style: none; border: 1px solid var(--ink); background: var(--surface); }
.strata li { position: relative; flex: 0 1 26px; min-block-size: 2px; display: flex; }
.strata li + li { border-block-start: 1px solid color-mix(in oklch, var(--ink) 35%, transparent); }
.strata :is(a, .gap) { flex: 1; display: block; }
.strata a { transition: filter var(--dur-fast) var(--ease-out-quad); }
.strata a:hover { filter: brightness(1.08); }
.strata a.is-here { box-shadow: inset 4px 0 0 var(--ink); }
.strata a:focus-visible { outline: var(--focus-ring); outline-offset: 1px; position: relative; z-index: 1; }
.strata a.is-marker { background: var(--k-marker-line); }
.strata .gap { border: 0; background: var(--canvas) !important; outline: 1px dashed var(--hatch); outline-offset: -3px; }
.strata .bed { flex: 0 0 4px; min-block-size: 4px; border: 0; }
.strata .bed-refusal { background: var(--k-refusal-line); }
.strata .bed-deleted { background: var(--ink); }
.strata .bed-untold { background: repeating-linear-gradient(90deg, var(--hatch) 0 4px, transparent 4px 8px); }
.strata .h-archived { opacity: 0.55; }
/* The depth scale: a position beside its own stratum, wherever that falls. */
.strata li[data-tick]::before { content: attr(data-tick); position: absolute; inset-inline-end: calc(100% + 7px); inset-block-start: 50%; translate: 0 -50%; font: var(--fw-medium) 0.6875rem / 1 var(--narrow); color: var(--ink-subtle); }
.strata li[data-tick]::after { content: ""; position: absolute; inset-inline-end: 100%; inset-block-start: 50%; inline-size: 5px; border-block-start: 1px solid var(--ink-subtle); }
/* A seal: a bracket down the side of what it covers. */
.strata li.is-sealed > * { border-inline-end: 4px solid var(--k-marker-line); }
.s-1 { background-color: var(--series-1); } .s-2 { background-color: var(--series-2); } .s-3 { background-color: var(--series-3); }
.s-4 { background-color: var(--series-4); } .s-5 { background-color: var(--series-5); } .s-6 { background-color: var(--series-6); }
.core-foot { font: var(--fw-medium) var(--fs-2xs) / 1.3 var(--narrow); letter-spacing: var(--tr-wide); color: var(--ink-subtle); }
/* Narrow: the core lies on its side above the table, the same strata read left to right. */
@media (width < 60rem) {
	.cored { grid-template-columns: minmax(0, 1fr); }
	.core { position: static; max-block-size: none; padding-inline: 0; }
	.strata { flex-direction: row; block-size: 30px; }
	.strata li { flex: 1 1 0; min-inline-size: 2px; min-block-size: 0; }
	.strata li + li { border-block-start: 0; border-inline-start: 1px solid color-mix(in oklch, var(--ink) 35%, transparent); }
	.strata .bed { flex: 0 0 4px; min-inline-size: 4px; }
	.strata li[data-tick]::before, .strata li[data-tick]::after { content: none; }
	.strata li.is-sealed > * { border-inline-end: 0; border-block-end: 4px solid var(--k-marker-line); }
}

/* ---------- matrix ---------- */

.matrix th[scope="row"] { white-space: nowrap; background: var(--surface); position: sticky; inset-inline-start: 0; }
.matrix td { min-inline-size: 9.5rem; }
.matrix td.is-empty { background: var(--canvas); }
.outcome { display: grid; gap: 4px; justify-items: start; }
.outcome + .outcome { margin-block-start: var(--sp-2); padding-block-start: var(--sp-2); border-block-start: 1px dashed var(--hairline-strong); }
.to-phase { display: inline-flex; white-space: nowrap; align-items: center; gap: 5px; font-size: var(--fs-xs); color: var(--ink-muted); }

/* ---------- stream ---------- */

.scrub { display: none; align-items: center; gap: var(--sp-4); padding: var(--sp-3) var(--sp-4); border: 1px solid var(--hairline); background: var(--surface); position: sticky; inset-block-start: 0; z-index: 2; }
.js .scrub { display: flex; }
.scrub-scale { flex: 1; display: grid; gap: 2px; }
.scrub input[type="range"] { appearance: none; inline-size: 100%; block-size: 18px; margin: 0; background: transparent; cursor: pointer; }
.scrub input[type="range"]::-webkit-slider-runnable-track { block-size: 2px; background: var(--ink); }
.scrub input[type="range"]::-moz-range-track { block-size: 2px; background: var(--ink); }
.scrub input[type="range"]::-webkit-slider-thumb { appearance: none; inline-size: 10px; block-size: 18px; margin-block-start: -8px; border: 0; border-radius: 0; background: var(--ink); }
.scrub input[type="range"]::-moz-range-thumb { inline-size: 10px; block-size: 18px; border: 0; border-radius: 0; background: var(--ink); }
.scrub input[type="range"]:focus-visible { outline: var(--focus-ring); outline-offset: 2px; }
.scrub-ticks { display: flex; justify-content: space-between; padding-inline: 5px; font: var(--fw-medium) 0.6875rem / 1 var(--narrow); color: var(--ink-subtle); }
.scrub-ticks span { inline-size: 0; display: grid; justify-items: center; gap: 2px; white-space: nowrap; }
.scrub-ticks span::before { content: ""; block-size: 5px; border-inline-start: 1px solid var(--ink-subtle); }
.scrub output { min-inline-size: 5.5rem; font: var(--fw-semibold) var(--fs-md) / 1 var(--font-sans); }
.versions { display: grid; gap: var(--sp-3); margin: 0; padding: 0; list-style: none; }
.version { display: grid; grid-template-columns: 6.5rem minmax(0, 1fr) minmax(0, 1fr); gap: 0; border: 1px solid var(--hairline); background: var(--surface); }
.version > * { padding: var(--sp-3) var(--sp-4); min-inline-size: 0; }
.version > * + * { border-inline-start: 1px solid var(--hairline); }
.version-n { font: var(--fw-semibold) var(--fs-xl) / 1 var(--font-sans); color: var(--ink); display: grid; align-content: start; gap: var(--sp-1); }
.version-n small { font: var(--fw-medium) var(--fs-2xs) / 1.2 var(--narrow); letter-spacing: var(--tr-wide); color: var(--ink-subtle); }
.version h3 { font-size: var(--fs-md); display: flex; flex-wrap: wrap; align-items: center; gap: var(--sp-2); margin-block-end: var(--sp-2); }
.js .versions[data-at] .version:not(.is-at) { display: none; }
@media (width < 52rem) { .version { grid-template-columns: minmax(0, 1fr); } .version > * + * { border-inline-start: 0; border-block-start: 1px solid var(--hairline); } }

/* ---------- waterfall ---------- */

.fall { display: grid; gap: 2px; margin: 0; padding: 0; list-style: none; }
.fall li { display: grid; grid-template-columns: minmax(10rem, 16rem) minmax(0, 1fr) 4.5rem; align-items: center; gap: var(--sp-3); font-size: var(--fs-xs); }
.fall .name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.fall .track { position: relative; block-size: 14px; background: var(--canvas); border-inline: 1px solid var(--hairline); }
.fall .bar { position: absolute; inset-block: 2px; min-inline-size: 2px; background: var(--ink); }
.fall .bar.d-1 { background: color-mix(in oklch, var(--ink) 68%, var(--canvas)); } .fall .bar.d-2 { background: color-mix(in oklch, var(--ink) 46%, var(--canvas)); } .fall .bar.d-3 { background: color-mix(in oklch, var(--ink) 30%, var(--canvas)); }
.fall .bar.is-error { background: var(--k-refusal-line); }
.fall .dur { text-align: end; font-family: var(--font-mono); color: var(--ink-muted); }

.lag { display: grid; grid-template-columns: minmax(0, 1fr) auto; align-items: center; gap: var(--sp-3); }
.lag-track { position: relative; block-size: 10px; border: 1px solid var(--ink-muted); background: var(--surface); }
.lag-fill { position: absolute; inset-block: 0; inset-inline-start: 0; background: var(--ink); }

.empty { padding: var(--sp-8) var(--sp-6); border: 1px dashed var(--hairline-strong); background: var(--surface); display: grid; gap: var(--sp-2); justify-items: start; }
.empty h3 { font-size: var(--fs-lg); }
.empty p { color: var(--ink-muted); max-inline-size: 62ch; }

.cards { display: grid; grid-template-columns: repeat(auto-fill, minmax(20rem, 1fr)); gap: var(--sp-4); margin: 0; padding: 0; list-style: none; }
.sheet { display: grid; gap: var(--sp-3); padding: var(--sp-5); border: 1px solid var(--hairline); background: var(--surface); align-content: start; }
.open-sheet { display: grid; gap: var(--sp-3); margin-block-start: var(--sp-6); padding: var(--sp-5); border: 1px dashed var(--hairline-strong); background: transparent; }
.open-sheet h3 { margin: 0; }
.open-sheet.is-over { border-style: solid; border-color: var(--ink); background: color-mix(in oklab, var(--ink) 5%, transparent); }
.open-row { display: flex; flex-wrap: wrap; align-items: center; gap: var(--sp-3); }
.open-row input[type="file"] { font: var(--fs-sm) / 1.4 var(--font-mono); color: var(--ink); max-inline-size: 100%; }
.open-row input[type="file"]::file-selector-button { min-block-size: 32px; margin-inline-end: var(--sp-3); padding: 0 var(--sp-3); border: 1px solid var(--ink); border-radius: var(--r-sm); background: transparent; color: var(--ink); font: var(--fw-semibold) var(--fs-sm) / 1 var(--font-sans); cursor: pointer; }
.open-hint { color: var(--ink-muted); font-size: var(--fs-sm); }
.open-refused { margin: 0; padding-inline-start: var(--sp-3); border-inline-start: 3px solid var(--k-refusal-line); color: var(--k-refusal-ink); font-size: var(--fs-sm); max-inline-size: 72ch; }
.sheet h3 a { color: var(--ink); text-decoration: none; }
.sheet h3 a:hover { text-decoration: underline; }

/* Acting on a running system: forms drawn from each action's fields. Ink for
   what acts, as for what is live: no kind's hue belongs to a button. */
.act-cards { grid-template-columns: repeat(auto-fill, minmax(17rem, 1fr)); margin-block-start: var(--sp-4); }
.act-card { padding: var(--sp-4); gap: var(--sp-4); }
.act-card form { display: grid; gap: var(--sp-3); }
.act-type { margin: 0; }
.field { display: grid; gap: 4px; margin: 0; }
.field label { display: flex; align-items: baseline; justify-content: space-between; gap: var(--sp-2); font: var(--fw-semibold) var(--fs-xs) / 1.2 var(--narrow); letter-spacing: 0.02em; color: var(--ink); }
.field .hint, .field label .hint { font: var(--fw-regular) var(--fs-xs) / 1.3 var(--font-mono); letter-spacing: 0; color: var(--ink-subtle); }
.field :is(input[type="text"], input[type="number"], select, textarea) { inline-size: 100%; min-block-size: 32px; padding: 5px var(--sp-2); border: 1px solid var(--hairline-strong); border-radius: var(--r-sm); background: var(--canvas); color: var(--ink); font: var(--fs-sm) / 1.4 var(--font-mono); }
.field textarea { resize: vertical; }
.field :is(input, select, textarea):focus-visible { outline: 2px solid var(--focus); outline-offset: 1px; border-color: var(--ink); }
.field :is(input, textarea):user-invalid { border-color: var(--k-refusal-line); box-shadow: inset 3px 0 0 var(--k-refusal-line); }
.field .error-msg { display: none; font-size: var(--fs-xs); color: var(--k-refusal-ink); }
.field :user-invalid + .error-msg { display: block; }
.field.is-check { grid-template-columns: auto 1fr; align-items: center; justify-content: start; gap: var(--sp-2); }
.field.is-check input { order: -1; inline-size: 16px; block-size: 16px; accent-color: var(--ink); }
.act-buttons { display: flex; flex-wrap: wrap; gap: var(--sp-2); margin: 0; padding-block-start: var(--sp-1); }
.btn { min-block-size: 32px; padding: 0 var(--sp-3); border: 1px solid var(--ink); border-radius: var(--r-sm); background: var(--ink); color: var(--canvas); font: var(--fw-semibold) var(--fs-sm) / 1 var(--font-sans); cursor: pointer; }
.btn.is-quiet { background: transparent; color: var(--ink); }
.btn:hover { background: color-mix(in oklab, var(--ink) 86%, var(--canvas)); }
.btn.is-quiet:hover { background: color-mix(in oklab, var(--ink) 8%, transparent); }
.btn:focus-visible { outline: 2px solid var(--focus); outline-offset: 2px; }
.act-answer { display: flex; flex-wrap: wrap; align-items: center; gap: var(--sp-2); padding-block-start: var(--sp-3); border-block-start: 2px solid var(--ink); font-size: var(--fs-sm); color: var(--ink-muted); }
.act-answer > .payload, .act-answer > .act-text { flex: 1 1 100%; margin: 0; min-inline-size: 0; }
.act-answer .payload { overflow-x: auto; }
.act-text figcaption { margin-block-end: 4px; font: var(--fw-semibold) var(--fs-xs) / 1 var(--narrow); letter-spacing: 0.07em; text-transform: uppercase; color: var(--ink-subtle); }
.act-cards > li:has(.act-text) { grid-column: 1 / -1; }

.timeline { margin: 0; padding: 0; list-style: none; display: grid; }
.timeline li { display: grid; grid-template-columns: 6.5rem 1rem minmax(0, 1fr); gap: var(--sp-3); padding-block: var(--sp-2); }
.timeline time { font-family: var(--font-mono); font-size: var(--fs-xs); color: var(--ink-subtle); padding-block-start: 2px; }
.timeline .pin { position: relative; }
.timeline .pin::before { content: ""; position: absolute; inset-inline-start: 50%; inset-block: -8px; border-inline-start: 1px solid var(--hairline-strong); }
.timeline li:first-child .pin::before { inset-block-start: 8px; }
.timeline li:last-child .pin::before { inset-block-end: calc(100% - 8px); }
.timeline .pin::after { content: ""; position: absolute; inset-inline-start: 50%; inset-block-start: 5px; inline-size: 9px; block-size: 9px; translate: -50% 0; border: 1.5px solid var(--ink); background: var(--surface); }
.timeline .is-end .pin::after { background: var(--ink); }

/* Narrow: the rail lies down. Each group is one row that scrolls sideways, so
   the page's own head is still inside the first screen. */
@media (width < 52rem) {
	.shell { grid-template-columns: minmax(0, 1fr); }
	.rail { position: static; block-size: auto; overflow: visible; }
	.brand { padding: var(--sp-3) var(--sp-4); }
	.rail-group { display: flex; align-items: center; gap: var(--sp-3); padding: 6px var(--sp-4); overflow-x: auto; scrollbar-width: none; }
	.rail-title { flex: none; padding: 0; max-inline-size: 9rem; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
	.rail-title b { display: none; }
	.rail-list { display: flex; flex: none; gap: 2px; }
	.rail-list a { white-space: nowrap; gap: 6px; }
	.rail-list a[aria-current="true"]::after { margin-inline-start: 0; }
	.rail-sub { margin: 0; padding: 0; border: 0; }
	.rail-foot { display: none; }
	.page-head, .body { padding-inline: var(--sp-4); }
	.page-head h1 { font-size: var(--fs-2xl); }
	.facts { margin-inline: calc(var(--sp-4) * -1); padding: var(--sp-1) var(--sp-4); }
	.facts > div { flex: 1 1 44%; min-block-size: 28px; margin: 0; padding: 2px 0; border: 0; }
}

@media (forced-colors: active) {
	.strata a, .sw { forced-color-adjust: none; }
}
`;
