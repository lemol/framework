---
name: Inspector
description: A survey sheet for an event-sourced system — what it is, what a run laid down, and what state every personal value is in.
colors:
  canvas: "oklch(0.962 0.008 205)"
  surface: "oklch(0.985 0.005 205)"
  surface-raised: "oklch(0.995 0.003 205)"
  surface-hover: "oklch(0.936 0.013 205)"
  surface-active: "oklch(0.905 0.018 205)"
  hairline: "oklch(0.875 0.015 210)"
  hairline-strong: "oklch(0.74 0.022 215)"
  ink: "oklch(0.235 0.032 238)"
  ink-muted: "oklch(0.4 0.032 232)"
  ink-subtle: "oklch(0.5 0.028 228)"
  rail: "oklch(0.275 0.046 216)"
  rail-ink: "oklch(0.945 0.014 205)"
  rail-muted: "oklch(0.78 0.03 210)"
  accent: "oklch(0.4 0.085 222)"
  link: "oklch(0.4 0.12 250)"
  link-hover: "oklch(0.31 0.12 250)"
  focus: "oklch(0.52 0.23 292)"
  command-fill: "oklch(0.905 0.085 250)"
  command-line: "oklch(0.53 0.13 250)"
  command-ink: "oklch(0.33 0.1 250)"
  event-fill: "oklch(0.905 0.085 68)"
  event-line: "oklch(0.53 0.13 68)"
  event-ink: "oklch(0.33 0.1 68)"
  phase-fill: "oklch(0.905 0.085 98)"
  phase-line: "oklch(0.53 0.13 98)"
  phase-ink: "oklch(0.33 0.1 98)"
  readmodel-fill: "oklch(0.905 0.085 152)"
  readmodel-line: "oklch(0.53 0.13 152)"
  readmodel-ink: "oklch(0.33 0.1 152)"
  process-fill: "oklch(0.905 0.085 305)"
  process-line: "oklch(0.53 0.13 305)"
  process-ink: "oklch(0.33 0.1 305)"
  personal-fill: "oklch(0.905 0.085 352)"
  personal-line: "oklch(0.53 0.13 352)"
  personal-ink: "oklch(0.33 0.1 352)"
  refusal-fill: "oklch(0.905 0.085 30)"
  refusal-line: "oklch(0.53 0.13 30)"
  refusal-ink: "oklch(0.33 0.1 30)"
  marker-fill: "oklch(0.905 0.03 228)"
  marker-line: "oklch(0.53 0.075 228)"
  marker-ink: "oklch(0.33 0.045 228)"
  series-1: "oklch(0.82 0.1 68)"
  series-2: "oklch(0.68 0.1 68)"
  series-3: "oklch(0.9 0.1 68)"
  series-4: "oklch(0.6 0.1 68)"
  series-5: "oklch(0.75 0.1 68)"
  series-6: "oklch(0.94 0.1 68)"
  success: "oklch(0.44 0.11 152)"
  success-subtle: "oklch(0.94 0.035 152)"
  success-border: "oklch(0.8 0.07 152)"
  warning: "oklch(0.47 0.105 72)"
  warning-subtle: "oklch(0.945 0.045 82)"
  warning-border: "oklch(0.82 0.09 78)"
  danger: "oklch(0.46 0.155 30)"
  danger-subtle: "oklch(0.94 0.03 30)"
  danger-border: "oklch(0.8 0.075 30)"
typography:
  headline:
    fontFamily: "Archivo, ui-sans-serif, system-ui, sans-serif"
    fontSize: "1.75rem"
    fontWeight: 600
    lineHeight: 1.15
    letterSpacing: "-0.012em"
  title:
    fontFamily: "Archivo, ui-sans-serif, system-ui, sans-serif"
    fontSize: "1.1875rem"
    fontWeight: 600
    lineHeight: 1.5
    letterSpacing: "-0.012em"
  subtitle:
    fontFamily: "Archivo, ui-sans-serif, system-ui, sans-serif"
    fontSize: "1rem"
    fontWeight: 600
    lineHeight: 1.5
  body:
    fontFamily: "Archivo, ui-sans-serif, system-ui, sans-serif"
    fontSize: "0.875rem"
    fontWeight: 400
    lineHeight: 1.5
    fontFeature: "tnum"
  dense:
    fontFamily: "Archivo, ui-sans-serif, system-ui, sans-serif"
    fontSize: "0.8125rem"
    fontWeight: 400
    lineHeight: 1.5
    fontFeature: "tnum"
  label:
    fontFamily: "Archivo Narrow, Archivo, ui-sans-serif, system-ui, sans-serif"
    fontSize: "0.6875rem"
    fontWeight: 500
    lineHeight: 1.2
    letterSpacing: "0.07em"
  column-head:
    fontFamily: "Archivo Narrow, Archivo, ui-sans-serif, system-ui, sans-serif"
    fontSize: "0.6875rem"
    fontWeight: 600
    lineHeight: 1.3
    letterSpacing: "0.07em"
  legend:
    fontFamily: "Archivo Narrow, Archivo, ui-sans-serif, system-ui, sans-serif"
    fontSize: "0.75rem"
    fontWeight: 500
    lineHeight: 1.2
    letterSpacing: "0.02em"
  mono:
    fontFamily: "ui-monospace, SFMono-Regular, Menlo, Consolas, Liberation Mono, monospace"
    fontSize: "0.75rem"
    fontWeight: 400
    lineHeight: 1.6
rounded:
  xs: "1px"
  sm: "2px"
  md: "3px"
  lg: "4px"
  xl: "6px"
  pill: "9999px"
spacing:
  sp-1: "4px"
  sp-2: "8px"
  sp-3: "12px"
  sp-4: "16px"
  sp-5: "20px"
  sp-6: "24px"
  sp-8: "32px"
  sp-10: "40px"
  sp-12: "48px"
  sp-16: "64px"
  sp-24: "96px"
components:
  chip:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink-muted}"
    typography: "{typography.legend}"
    rounded: "{rounded.sm}"
    padding: "0 7px"
    height: "20px"
  chip-command:
    backgroundColor: "{colors.command-fill}"
    textColor: "{colors.command-ink}"
  chip-event:
    backgroundColor: "{colors.event-fill}"
    textColor: "{colors.event-ink}"
  chip-phase:
    backgroundColor: "{colors.phase-fill}"
    textColor: "{colors.phase-ink}"
  chip-readmodel:
    backgroundColor: "{colors.readmodel-fill}"
    textColor: "{colors.readmodel-ink}"
  chip-process:
    backgroundColor: "{colors.process-fill}"
    textColor: "{colors.process-ink}"
  chip-personal:
    backgroundColor: "{colors.personal-fill}"
    textColor: "{colors.personal-ink}"
  chip-refusal:
    backgroundColor: "{colors.refusal-fill}"
    textColor: "{colors.refusal-ink}"
  chip-marker:
    backgroundColor: "{colors.marker-fill}"
    textColor: "{colors.marker-ink}"
  evidence-recording:
    backgroundColor: "{colors.ink}"
    textColor: "{colors.canvas}"
    typography: "{typography.label}"
    rounded: "{rounded.sm}"
    padding: "1px 6px"
  evidence-spec:
    textColor: "{colors.ink-muted}"
    typography: "{typography.label}"
    rounded: "{rounded.sm}"
    padding: "1px 6px"
  evidence-explored:
    textColor: "{colors.ink-subtle}"
    typography: "{typography.label}"
    rounded: "{rounded.sm}"
    padding: "1px 6px"
  masked-value:
    backgroundColor: "{colors.personal-fill}"
    textColor: "{colors.personal-ink}"
    typography: "{typography.legend}"
    rounded: "{rounded.sm}"
    padding: "0 5px"
  rail-link:
    textColor: "{colors.rail-muted}"
    typography: "{typography.dense}"
    rounded: "{rounded.md}"
    padding: "0 8px"
    height: "30px"
  rail-link-current:
    backgroundColor: "{colors.rail-ink}"
    textColor: "{colors.rail}"
  page-head:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    typography: "{typography.headline}"
    padding: "24px 32px 20px"
  title-block:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    typography: "{typography.body}"
    height: "36px"
  panel:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    rounded: "0px"
  table-head:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink-muted}"
    typography: "{typography.column-head}"
    padding: "7px 12px"
  table-cell:
    textColor: "{colors.ink}"
    typography: "{typography.dense}"
    padding: "7px 12px"
  core-stratum:
    backgroundColor: "{colors.series-1}"
    height: "26px"
  waterfall-bar:
    backgroundColor: "{colors.ink}"
    height: "10px"
---

# Design System: Inspector

## Overview

**Creative North Star: "The Survey Sheet"**

The Inspector reads a system the way a geological survey reads the ground. A log is laid down in order and never dug up, so a recording is drawn as a core: strata by position on a depth scale. Around it sits a printed sheet: a cool pale ground, blue-black ink, a dark bottle-slate rail down the left, and a legend that says what each colour is and what each hatch means. Nothing on the sheet is decorative. A colour names a kind of thing, a hatch names the state of a value, and a rule under a head says where a section starts.

It is dense and flat. One tight type scale carries everything from a column head (0.6875rem) to a page name (1.75rem); rank comes from weight, the narrow width, and a 2px ink rule before it comes from size. Panels are square, bordered with a hairline, and never lifted off the ground. The light and dark sheets are the same hues at other lightnesses.

Every page is a finished document as served: tables, drawn diagrams, the core with a link on every stratum. A script only adds zoom, tracing, a scrubber, and the core following the reader.

**Key Characteristics:**
- A legend, not a palette: eight kind hues and five hatches, each with one meaning, decoded in the rail.
- Flat printed sheet: hairlines and ink rules for structure, no shadows, corners at 0 to 3px.
- One scale, three voices: Archivo for text, Archivo Narrow for legends and column heads, monospace for ids and payloads only.
- A table beside every picture, telling the same facts.
- Complete without script; one dark rail and one stacked column on narrow screens.

## Colors

Cool, blue-leaning neutrals carry the sheet; saturated colour appears only as the legend. All values are OKLCH, and each has a dark-scheme counterpart of the same hue (in the sidecar).

### Primary
- **Survey Ink** (`ink`): text, the 2px rules under the page head and every section head, the core's frame, waterfall bars, the scrubber, the "seen" evidence mark. Ink is the sheet's strongest mark and does the work an accent colour does elsewhere.
- **Bottle Slate** (`rail`, with `rail-ink` and `rail-muted`): the navigation rail and nothing else. The current page is the rail inverted: `rail-ink` ground, `rail` text.
- **Chart Blue** (`link`, `link-hover`): underlined text links. **Slate Teal** (`accent`) is the theme's control accent (native form controls, the library's own components); it is not used for emphasis in the sheet.
- **Signal Violet** (`focus`): the 2px focus ring, 2px offset. Deliberately no legend hue, so it reads on any fill.

### Secondary: the legend of kinds
Each kind has three steps from one hue: a pale **fill** (L 0.905), a **line** (L 0.53) for borders, strokes and solid swatches, and an **ink** (L 0.33) for text on the fill.
- **Command Blue** (hue 250): a command, a message in a sequence diagram.
- **Event Ochre** (hue 68): an event, and every stratum of the core.
- **Phase Yellow** (hue 98): an aggregate's phase and the aggregate itself as an actor. The token is named `--k-aggregate-*`; the key calls it "phase".
- **Read Model Green** (hue 152): a projection.
- **Process Violet** (hue 305): a process manager.
- **Personal Magenta** (hue 352): personal data, masked values, a privacy operation's row.
- **Refusal Brick** (hue 30): a refused dispatch, a failed span, a refusal bed in the core.
- **Marker Slate** (hue 228, low chroma): system markers and seals.

### Tertiary: series tints
- **Core Ochres** (`series-1` to `series-6`): six depths of the event hue, alternating light and dark. They tell one aggregate type from the next inside the core and on stream chips. They are all ochre because every stratum is an event.

### Neutral
- **Pale Ground** (`canvas`): the page behind the panels, empty matrix cells, a diagram's cluster and key strip.
- **Sheet** (`surface`): panels, tables, the page head and title block. `surface-raised` is for controls sitting on a panel; `surface-hover` and `surface-active` are row and button states.
- **Hairline** (`hairline`, `hairline-strong`): panel borders and row dividers; the strong step for chip borders, dashed voids and cluster outlines.
- **Muted and Subtle Ink** (`ink-muted`, `ink-subtle`): secondary text; labels, ticks and captions.

### Status
`success`, `warning` and `danger` (each with a `-subtle` ground and `-border`) come from the shared token theme and tint status chips and callouts: live, sound, restricted, missing. They are not part of the legend. Three of them fall on or near legend hues (danger on refusal, success on read model, warning beside event); that overlap is an unresolved conflict with the One Hue rule, not a licence to extend it.

### Named Rules
**The One Hue Rule.** One hue per kind of thing: command, event, phase, read model, process, personal data, refusal, marker. A kind hue is never used for anything that is not that kind. If a new thing needs colour, it is either one of the eight or it is drawn in ink.

**The Same Hue, Deeper Rule.** Members of one kind are told apart by depth of tint, never by borrowing another kind's hue. The core's aggregate types are six ochres.

**The Ink Depth Rule.** Nesting is shown by depth of ink, not hue: waterfall bars step from full ink to 68%, 46% and 30% ink mixed into the ground. Only an error leaves ink, for refusal brick.

**The Turned Sheet Rule.** Dark is the same sheet at night: every hue holds and only lightness turns over. Colours are declared in pairs with `light-dark()`; never design a dark-only colour.

## Typography

**Text Font:** Archivo (variable, 400 to 700; with ui-sans-serif, system-ui)
**Legend Font:** Archivo Narrow (variable, 500 to 600; falls back to Archivo)
**Mono Font:** the system monospace stack (ui-monospace, SFMono-Regular, Menlo, Consolas)

**Character:** A grotesque and its own narrow cut, as on a printed map: the regular width for reading, the narrow width in small tracked capitals for everything that labels. Both are self-hosted Latin subsets under the SIL Open Font License. Numerals are tabular everywhere.

### Hierarchy
- **Headline** (600, 1.75rem, 1.15, -0.012em): the page name, one per page. 1.4375rem below 52rem.
- **Title** (600, 1.1875rem, -0.012em): a section head, always sitting on a 2px ink rule.
- **Subtitle** (600, 1rem): a panel or card head. Inside a version row it drops to 0.875rem.
- **Body** (400, 0.875rem, 1.5): running text, ledes (muted ink, 68ch at most), title-block values (600).
- **Dense** (400, 0.8125rem): table cells, rail links, notes (72ch at most).
- **Label** (Archivo Narrow 500, 0.6875rem, 0.07em, uppercase): title-block terms, rail group titles, field labels, stacked-table labels.
- **Column Head** (Archivo Narrow 600, 0.6875rem, 0.07em, uppercase): table column heads.
- **Legend** (Archivo Narrow 500, 0.75rem, 0.02em, mixed case): chips, keys, captions, breadcrumbs, masked values. Evidence marks use it at 0.6875rem.
- **Mono** (0.75rem, 1.6; inline code at 0.92em): ids, timestamps, durations, payloads.

### Named Rules
**The Rank Without Size Rule.** The scale runs only from 0.6875rem to 1.75rem. Raise rank with weight (600), with the narrow width in capitals, or with a rule underneath, before reaching for a larger size.

**The Narrow Labels Rule.** Archivo Narrow capitals label data: a column, a term, a key, a group in the rail. They do not sit above a heading as a kicker, and they are never used for a sentence.

**The Mono For Machine Text Rule.** Monospace is for what a machine wrote: ids, timestamps, durations, payload fields. Names of kinds, counts and prose stay in Archivo.

## Layout

A two-column shell: a sticky rail (15.5rem) and the page. The page is a head, an optional title block, and a body of sections.

- **Page head:** name and lede on the left, the recording's standing chips on the right; padding 24px 32px 20px on the sheet colour, closed by a 2px ink rule. Breadcrumbs appear only when there are two or more.
- **Title block:** directly under the head, one ruled line of term and value pairs (36px minimum, hairline dividers between pairs) saying what the page holds. It replaces stat cards.
- **Body:** 32px side padding, sections 40px apart, 16px between a section's parts. Each section opens with a head on a 2px ink rule; a short explanation or a key may sit on the same line at the right.
- **Picture and table:** a diagram and the table of the same facts sit side by side, 3fr to 2fr (table at least 19rem), and stack below 76rem.
- **The core:** on recording pages a 5.25rem column at the left of the work area holds the core, sticky, beside the log table.
- **Rhythm:** a 4px base scale (4, 8, 12, 16, 20, 24, 32, 40, 48, 64, 96). Table rows are 7px by 12px; three densities exist in the theme (compact 4px, default 7px, touch 44px rows).

Responsive behaviour is structural, not a shrink:
- Below 52rem the rail lies down: each group becomes one row that scrolls sideways, the key leaves the rail and appears above the content it decodes, side padding drops to 16px, and title-block pairs wrap two to a row.
- Below 60rem the core lies on its side above the table: the same strata read left to right in a 30px band, and a seal's bracket moves from the side to the bottom edge.
- Tables respond to their own container: under 34rem a table becomes a stack of records, each cell carrying its column name as a label.

### Named Rules
**The Never Smaller Than Its Type Rule.** A diagram is drawn at the size its type was set for (node labels 13.5px) and scrolls inside its frame when it is wider. It is never scaled down to fit. Zoom is the reader's choice, in fixed steps from 0.5 to 3.

**The Complete Without Script Rule.** Every page is whole as served. Anything a script adds (zoom tools, the scrubber, tracing a node, the core's "you are here") is hidden or inert until the script marks the document, and the unscripted page shows all the facts: every version listed, every stratum a link to its row.

**The Table Beside It Rule.** Every diagram has the same facts in a table next to it. Picking a node marks its row.

## Elevation & Depth

Flat. The sheet has two planes told apart by tone, the pale ground and the slightly lighter panels on it, and structure is drawn: 1px hairlines around panels and between rows, 1px ink under a table's column heads, 2px ink under heads. The theme carries shadow tokens for the shared library's overlays; the Inspector's own stylesheet uses none.

Sticky parts (the rail, table heads, the scrubber, the core) stay in the plane and are separated by their own border or ground, not a shadow.

Motion is as quiet as the surface: 140ms ease-out colour and opacity changes on hover and on tracing, and a 160ms cross-fade between pages in which the rail holds still. The cross-fade runs only when the reader has not asked for reduced motion.

### Named Rules
**The Printed Sheet Rule.** Nothing floats. Depth is a hairline, a rule or a step of ground tone; a shadow is never used to separate one panel from another.

## Shapes

Crisp, as printed. Panels, tables, diagrams, the core, bars, swatches and the scrubber's thumb are square (0px). Small inline marks are barely eased: chips, evidence marks and masked values at 2px; rail links, the skip link and buttons at 3px. Nothing is a pill, and diagram nodes keep the shapes their notation gives them (stadium for a command, box for an event, cylinder for a read model) with a 2px corner.

Line style carries meaning and is never decorative:
- **Solid 1px hairline:** a panel, a row.
- **Solid ink, 1px or 2px:** the start of a section; the head of a table; the frame of the core.
- **Dashed:** something absent or only possible. An erased value, the void a deleted event left, an "explored" decision, a quiet chip, an empty state, a diagram's cluster.

The hatches are the system's signature form: 4px patterns drawn in 62% ink over whatever tint lies beneath.

## Components

### Kind chips
The unit of the legend: a small label that says what kind of thing a name is.
- **Shape:** 20px tall, 0 7px padding, 2px corners, 1px border, Legend type, never wraps.
- **Plain:** sheet ground, strong hairline, muted ink. As a link, the border and text turn to ink on hover.
- **Kind:** the kind's fill, line as border, ink as text. One variant per kind.
- **Status:** the theme's success, warning or danger tone, for standing (live, restricted, sound, missing).
- **Quiet:** plain with a dashed border, for what is archived, forgotten or not applicable.

### Evidence marks
How a decision is known, by weight of mark: **seen in a recording** is filled ink with ground-colour text, **stated by a spec** is a solid muted outline, **explored** is a dashed outline in subtle ink. 0.6875rem Legend type, 1px 6px padding, 2px corners. A blank cell on the ground tone means never tried.

### Hatches and the key
The second channel, for the state of a value. A hatch lies over a tint and never replaces it.
- **Stipple** (dots on a 4px grid): personal, in the clear.
- **Cross-hatch** (both diagonals): sealed.
- **One diagonal:** kept apart.
- **Dashed void** (no fill, dashed outline): erased.
- **Ruled** (horizontal lines every 3px): archived.

The key is an 11px swatch plus a Legend-type label. One key in the foot of the rail decodes every colour (solid swatches in the kind's line colour, two columns) and every hatch (one column). When the rail lies down, the key appears above the content instead.

### Masked value
A personal value that is not shown: a magenta chip holding the hatch swatch of its state, its category and its state in words ("name · in the clear"). An erased value is the same chip emptied: transparent, dashed, subtle ink. A masked value is never drawn as if it were the value.

### Rail
- **Style:** bottle-slate ground, pale ink; groups separated by a faint white line (13% white). Each group has a Narrow-capitals title, with the system's or recording's name under it in 0.875rem semibold.
- **Links:** 30px tall, 3px corners, 0.8125rem, muted until hover (11% white ground, full ink). Counts sit at the right in 0.6875rem.
- **Current page:** inverted, pale ground with slate text, semibold. The current system is marked by weight and a 6px square.
- **Brand mark:** an 18 by 26px core in miniature, five strata carrying the hatches.
- **Narrow:** each group is one sideways-scrolling row.

### Title block
A definition list in one ruled line under the page head: a Narrow-capitals term, a semibold value, and an optional small qualifier in muted ink ("EVENTS 21 the log ran to 23"). Pairs are divided by hairlines and the line closes with one.

### Tables
- **Frame:** a hairline panel that scrolls on its own and is focusable; the caption sits inside the top edge in Legend type.
- **Head:** sticky, Column Head type, closed by a 1px ink rule.
- **Rows:** 7px 12px cells, hairline dividers, top-aligned; hover takes `surface-hover`. Numbers and times are right-aligned mono in muted ink.
- **Rows that are not events:** a refusal row is washed with 45% refusal fill, a privacy operation with 38% personal fill, a seal with 55% marker fill. An archived row drops to subtle ink.
- **Grouped rows:** a group's first row takes a top rule in subtle ink; the group cell (17rem) has a right hairline.
- **Narrow:** under 34rem of its own width the table becomes stacked records.

### Decision matrix
Phases down, commands across, whole cells filled. A cell holds one or more outcomes: the events stored or the refusal as kind chips, the phase reached after a drawn arrow, then the evidence marks. Outcomes in one cell are separated by a dashed line. The phase column stays put while the matrix scrolls sideways; a never-tried cell is the bare ground.

### Diagrams
Drawn on the server as SVG inside a hairline panel with 20px padding, at their natural size. Nodes take their kind's fill and line by the prefix of their id; clusters are ground-toned with a dashed outline and a Narrow-capitals label; edges and edge labels are muted ink. An event that holds personal data is stippled magenta over its ochre, with the field named in magenta italic. With script, picking a node keeps it and what it touches lit, dims the rest to 22%, outlines the node in 2px ink and marks its row.

### The core
The signature component: the whole log as a column of strata, one per position, inside a 1px ink frame.
- **Stratum:** up to 26px tall and never under 2px, tinted with its aggregate type's series ochre, hatched by the strongest state of what it holds, divided from the next by a 35% ink line. Each is a link to its row.
- **Depth scale:** position numbers in Narrow type with a 5px tick at the left, at the first, the last and every round step.
- **Beds:** what stored nothing is a 4px bed where it happened, refusal brick for a refused dispatch and ink for a deleted stream.
- **Voids:** a position whose event was deleted is the ground showing through with a dashed inner outline.
- **Seals and markers:** a seal is a 4px marker-slate bracket down the side of what it covers; a system marker is a solid marker-slate stratum.
- **Here:** with script, strata whose rows are on screen take a 4px ink bar at their left edge.

### Scrubber and versions
A stream's states are a list of version rows (version number, what was stored, state after), each a three-column hairline panel; fields that changed are highlighted in the state. With script a sticky scrubber appears: a 2px ink track with a square 10 by 18px ink thumb, ticks beneath, and a check to show every version.

### Waterfall and lag
A span per row: name, a 14px track on the ground tone with an ink bar inset 2px, and a mono duration. Depth lightens the bar (see the Ink Depth rule); a failed span is refusal brick. A consumer's lag is the same idea in one bar: a 10px outlined track filled with ink to where it stands.

### Timeline
A subject's history as dated rows: mono time, a square 9px pin on a hairline spine (hollow, filled ink at an end such as a forget), then what happened.

### Live control
On a recording's pages of a system that is running, one button in the page head: ink-filled with a small round dot and `following · tip N` in Archivo Narrow; pressed again it empties to an outline and reads `paused · N new`, and an unreachable source reads the same hollow way. Ink, not a legend hue: being live is no kind of thing. The dot beats slowly under `prefers-reduced-motion: no-preference` only. Rows that arrived with the last refresh carry a 2px ink bar at their leading edge. The button is rendered hidden and shown by the script that makes it work.

### Action forms
The Act page of a playground draws each action as square hairline cards on the surface colour, one per form: the command's chip at the head, each field as a Narrow label with its type in mono at the far end and a mono input on the canvas colour beneath, then an ink button and, where the action can be tried, an outlined one beside it. The answer is appended to the card that asked under a 2px ink rule: a status chip (success, refusal, warning), one sentence, the result as a payload, and any multi-line text in a block of its own that takes the full row.

### Open panel
At the foot of the home page, where a server answers: a dashed hairline panel with no fill, holding a heading, two muted lines on what is read and kept, a file field whose button is outlined in ink, and an ink Open button. With script it also takes files dropped anywhere on it; while files are held over it the dash turns to a solid ink line with a faint ink wash. A refusal is one line under a 3px refusal bar at its leading edge, worded "Not opened." and then why. A static build leaves the panel out.

### Empty state
A dashed panel with a plain head and one sentence saying what the bundle does not hold. The rail does not offer a view that has nothing to show.

## Do's and Don'ts

### Do:
- **Do** give a new element a kind hue only if it is that kind; otherwise draw it in ink or neutrals.
- **Do** show state with a hatch over the tint, and make sure the key that decodes it is on the page: in the rail, or above the content when the rail lies down.
- **Do** pair every kind colour with its word. Chips, keys and captions always carry text; colour and hatch are never the only signal.
- **Do** open a section with its head on a 2px ink rule, and summarise a page in the title block's one ruled line.
- **Do** put a table of the same facts beside every diagram.
- **Do** render the whole page on the server and let a script only add to it.
- **Do** declare colours in OKLCH pairs so the dark sheet keeps the hue.
- **Do** keep panels square with a 1px hairline, and inline marks at 2 to 3px corners.

### Don't:
- **Don't** use a kind hue for emphasis, selection, status or decoration.
- **Don't** tell two members of one kind apart with another kind's hue; use depth of tint.
- **Don't** colour nesting; lighten the ink.
- **Don't** scale a diagram down to fit its frame; let it scroll.
- **Don't** add shadows, gradients or lifted cards to separate content.
- **Don't** draw a masked or erased value as if it were the value.
- **Don't** draw an edge, a count or a state without its source.
- **Don't** set prose or names in monospace, or sentences in Narrow capitals.
- **Don't** reach past 1.75rem for a heading; rank comes from weight, width and rule.
