/**
 * What a script adds to pages that are already complete: zoom and tracing on
 * a diagram, the core following the reader, a scrubber over a stream's
 * versions. Each looks for its own marker and does nothing without it, and
 * each listens until its signal says the page it was added to is gone.
 */

const zoomSteps = [0.5, 0.75, 1, 1.25, 1.5, 2, 3];

function diagrams(root: ParentNode, signal: AbortSignal): void {
	for (const figure of root.querySelectorAll<HTMLElement>("[data-diagram]")) {
		const view = figure.querySelector<HTMLElement>(".diagram-view");
		const svg = view?.querySelector<SVGSVGElement>("svg");

		if (view == null || svg == null) continue;

		const width = svg.viewBox.baseVal.width;
		const height = svg.viewBox.baseVal.height;
		let step = zoomSteps.indexOf(1);

		// A picture is drawn at the size its type was set for and scrolls in
		// its frame when it is wider: it is never shrunk to fit.
		const apply = () => {
			const scale = zoomSteps[step] ?? 1;

			svg.style.width = scale === 1 ? "" : `${width * scale}px`;
			svg.style.height = scale === 1 ? "" : `${height * scale}px`;

			figure.toggleAttribute(
				"data-pans",
				view.scrollWidth > view.clientWidth ||
					view.scrollHeight > view.clientHeight,
			);
		};

		apply();

		figure.addEventListener(
			"click",
			(event) => {
				const button = (event.target as Element).closest<HTMLElement>(
					"[data-zoom]",
				);

				if (button === null) return;

				const kind = button.dataset.zoom;

				step =
					kind === "in"
						? Math.min(zoomSteps.length - 1, step + 1)
						: kind === "out"
							? Math.max(0, step - 1)
							: zoomSteps.indexOf(1);

				apply();
			},
			{ signal },
		);

		// Drag to pan once the picture is larger than its frame.
		let drag: { x: number; y: number; left: number; top: number } | null = null;

		view.addEventListener(
			"pointerdown",
			(event) => {
				if (!figure.hasAttribute("data-pans") || event.button !== 0) return;

				if ((event.target as Element).closest(".pele-node") !== null) return;

				drag = {
					x: event.clientX,
					y: event.clientY,
					left: view.scrollLeft,
					top: view.scrollTop,
				};

				view.setPointerCapture(event.pointerId);
			},
			{ signal },
		);

		view.addEventListener(
			"pointermove",
			(event) => {
				if (drag === null) return;

				view.scrollLeft = drag.left - (event.clientX - drag.x);
				view.scrollTop = drag.top - (event.clientY - drag.y);
			},
			{ signal },
		);

		const release = () => {
			drag = null;
		};

		view.addEventListener("pointerup", release, { signal });
		view.addEventListener("pointercancel", release, { signal });

		// Pick a node: it and what it touches stay lit, the rest recedes, and
		// the row that tells the same fact is marked in the table beside it.
		const light = (id: string | null) => {
			for (const lit of figure.querySelectorAll(".is-lit, .is-picked")) {
				lit.classList.remove("is-lit", "is-picked");
			}

			const scope = figure.parentElement ?? figure;

			for (const row of scope.querySelectorAll("tr.is-on")) {
				row.classList.remove("is-on");
			}

			if (id === null) {
				figure.removeAttribute("data-focus");

				return;
			}

			figure.setAttribute("data-focus", id);

			const picked = figure.querySelector(`.pele-node[data-id="${id}"]`);

			picked?.classList.add("is-lit", "is-picked");

			const ids = [...figure.querySelectorAll<SVGElement>(".pele-node")]
				.map((node) => node.dataset.id ?? "")
				.filter((each) => each !== "")
				.toSorted((a, b) => b.length - a.length);

			for (const edge of figure.querySelectorAll<SVGElement>(
				".pele-edge, .pele-edge-label",
			)) {
				const name = edge.dataset.id ?? "";

				if (!name.includes(id)) continue;

				edge.classList.add("is-lit");

				for (const other of ids) {
					if (other !== id && name.includes(other)) {
						figure
							.querySelector(`.pele-node[data-id="${other}"]`)
							?.classList.add("is-lit");
					}
				}
			}

			for (const row of scope.querySelectorAll<HTMLElement>("tr[data-node]")) {
				row.classList.toggle("is-on", row.dataset.node === id);
			}
		};

		view.addEventListener(
			"click",
			(event) => {
				const target = event.target as Element;
				const node = target.closest<SVGElement>(".pele-node");
				const id = node?.dataset.id ?? null;

				light(id !== null && figure.dataset.focus === id ? null : id);
			},
			{ signal },
		);
	}
}

function cores(root: ParentNode, signal: AbortSignal): void {
	for (const core of root.querySelectorAll<HTMLElement>("[data-core]")) {
		const strata = new Map(
			[...core.querySelectorAll<HTMLElement>("a[data-position]")].map(
				(each) => [each.dataset.position ?? "", each],
			),
		);

		const rows = document.querySelectorAll<HTMLElement>("tr[data-position]");

		if (rows.length === 0 || !("IntersectionObserver" in window)) continue;

		const observer = new IntersectionObserver((entries) => {
			for (const entry of entries) {
				const position = (entry.target as HTMLElement).dataset.position ?? "";

				strata.get(position)?.classList.toggle("is-here", entry.isIntersecting);
			}
		});

		for (const row of rows) observer.observe(row);

		signal.addEventListener("abort", () => observer.disconnect());
	}
}

function scrubbers(root: ParentNode, signal: AbortSignal): void {
	for (const scrub of root.querySelectorAll<HTMLElement>("[data-scrub]")) {
		const input = scrub.querySelector<HTMLInputElement>("input[type=range]");
		const output = scrub.querySelector<HTMLOutputElement>("output");
		const all = scrub.querySelector<HTMLInputElement>("input[type=checkbox]");

		const list = document.querySelector<HTMLElement>(
			`#${scrub.dataset.scrub ?? ""}`,
		);

		if (input === null || list === null) continue;

		const versions = [...list.querySelectorAll<HTMLElement>("[data-version]")];

		const show = () => {
			const everything = all?.checked ?? false;

			if (everything) {
				list.removeAttribute("data-at");
			} else {
				list.setAttribute("data-at", input.value);
			}

			for (const version of versions) {
				version.classList.toggle(
					"is-at",
					version.dataset.version === input.value,
				);
			}

			if (output !== null) {
				output.value = everything ? "every version" : `version ${input.value}`;
			}
		};

		// Moving the scale is asking for one version.
		input.addEventListener(
			"input",
			() => {
				if (all !== null) all.checked = false;

				show();
			},
			{ signal },
		);
		all?.addEventListener("change", show, { signal });
		show();
	}
}

/** What a revision of a followed system says, as its stream sends it. */
interface Revision {
	readonly revision: string;
	readonly events: number;
	readonly tip: number;
}

/**
 * A page of a system that is running follows it: when the stream says the
 * recording moved, the page is asked for again and its head, its body and
 * the rail's lists are replaced where they stand. Pausing leaves the page as
 * it is and counts what has happened since.
 */
function follow(root: Document, signal: AbortSignal): void {
	const first = root.querySelector<HTMLButtonElement>("button[data-live]");

	if (first === null || !("EventSource" in window)) return;

	const url = first.dataset.live ?? "";
	let shown = first.dataset.revision ?? "";
	let shownEvents = Number(first.dataset.events ?? 0);
	let latest: Revision | undefined;
	let following = true;
	let reachable = first.dataset.reachable !== "no";
	let busy = false;
	let again = false;

	const control = () =>
		root.querySelector<HTMLButtonElement>("button[data-live]");

	const paint = () => {
		const button = control();
		const label = button?.querySelector<HTMLElement>("[data-live-label]");

		if (button == null || label == null) return;

		const behind = Math.max(0, (latest?.events ?? shownEvents) - shownEvents);

		button.hidden = false;
		button.setAttribute("aria-pressed", String(following));
		button.dataset.reachable = reachable ? "yes" : "no";

		label.textContent = !reachable
			? "unreachable · showing the last read"
			: following
				? `following · tip ${latest?.tip ?? label.textContent?.split("tip ")[1] ?? ""}`
				: behind === 0
					? "paused"
					: `paused · ${behind} new`;
	};

	const swap = (next: Document) => {
		const before = Math.max(
			0,
			...[...root.querySelectorAll<HTMLElement>("tr[data-position]")].map(
				(row) => Number(row.dataset.position),
			),
		);

		// Someone reading the newest rows goes on reading the newest rows.
		const atFoot =
			window.innerHeight + window.scrollY >=
			root.documentElement.scrollHeight - 48;

		for (const selector of [".page-head", "main.body"]) {
			const from = next.querySelector(selector);
			const into = root.querySelector(selector);

			if (from !== null && into !== null) {
				into.replaceChildren(...from.childNodes);
			}
		}

		const groups = [...next.querySelectorAll(".rail > .rail-group")];
		const held = [...root.querySelectorAll(".rail > .rail-group")];

		for (const [index, group] of held.entries()) {
			const fresh = groups[index];

			if (fresh !== undefined) group.replaceWith(fresh);
		}

		root.title = next.title;

		const button = control();

		shown = button?.dataset.revision ?? shown;
		shownEvents = Number(button?.dataset.events ?? shownEvents);

		if (before > 0) {
			for (const row of root.querySelectorAll<HTMLElement>(
				"tr[data-position]",
			)) {
				row.classList.toggle("is-new", Number(row.dataset.position) > before);
			}
		}

		const main = root.querySelector<HTMLElement>("main.body");

		if (main !== null) {
			diagrams(main, signal);
			cores(main, signal);
			scrubbers(main, signal);
		}

		if (atFoot) {
			window.scrollTo({ top: root.documentElement.scrollHeight });
		}
	};

	const refresh = async (): Promise<void> => {
		if (busy) {
			again = true;

			return;
		}

		busy = true;

		try {
			const response = await fetch(location.href, {
				headers: { accept: "text/html" },
			});

			if (response.ok) {
				swap(
					new DOMParser().parseFromString(await response.text(), "text/html"),
				);
			}
		} catch {
			// The inspector itself could not be reached: the page stays as it is.
		} finally {
			busy = false;
			paint();
		}

		if (again) {
			again = false;

			await refresh();
		}
	};

	const source = new EventSource(url);

	signal.addEventListener("abort", () => source.close());

	source.addEventListener(
		"revision",
		(event) => {
			latest = JSON.parse((event as MessageEvent<string>).data) as Revision;
			reachable = true;
			paint();

			if (following && latest.revision !== shown) void refresh();
		},
		{ signal },
	);

	const lost = () => {
		reachable = false;
		paint();
	};

	source.addEventListener("unreadable", lost, { signal });
	source.addEventListener("error", lost, { signal });

	root.addEventListener(
		"click",
		(event) => {
			const target = event.target as Element;

			if (target.closest("button[data-live]") === null) return;

			following = !following;
			paint();

			if (following && latest !== undefined && latest.revision !== shown) {
				void refresh();
			}
		},
		{ signal },
	);

	paint();
}

/**
 * Files dropped on the home page's panel are handed to its file field and
 * sent as the form would send them: the same request, with or without script.
 */
function drops(root: Document, signal: AbortSignal): void {
	for (const form of root.querySelectorAll<HTMLFormElement>(
		"form[data-drop]",
	)) {
		const field = form.querySelector<HTMLInputElement>('input[type="file"]');
		const hint = form.querySelector<HTMLElement>(".open-hint");

		if (field === null) continue;

		if (hint !== null) hint.hidden = false;

		const over = (event: DragEvent) => {
			if (!event.dataTransfer?.types.includes("Files")) return;

			event.preventDefault();
			form.classList.add("is-over");
		};

		form.addEventListener("dragenter", over, { signal });
		form.addEventListener("dragover", over, { signal });

		form.addEventListener(
			"dragleave",
			(event) => {
				if (!form.contains(event.relatedTarget as Node | null)) {
					form.classList.remove("is-over");
				}
			},
			{ signal },
		);

		form.addEventListener(
			"drop",
			(event) => {
				const files = event.dataTransfer?.files;

				form.classList.remove("is-over");

				if (files === undefined || files.length === 0) return;

				event.preventDefault();
				field.files = files;
				form.requestSubmit();
			},
			{ signal },
		);
	}
}

let added: AbortController | undefined;

/**
 * Adds every behaviour to the page as it now stands, and takes away what an
 * earlier call added: a navigation answered in the page keeps the document
 * and many of its elements, so what listened to the last page must stop.
 */
export function enhance(root: Document): void {
	added?.abort();
	added = new AbortController();

	const { signal } = added;

	root.documentElement.classList.add("js");
	diagrams(root, signal);
	cores(root, signal);
	scrubbers(root, signal);
	follow(root, signal);
	drops(root, signal);
}

/**
 * Enhances the page now, and again whenever Remix has answered a navigation
 * in the page instead of loading a document: it tells of each one on the
 * window, with a promise that settles once the new page is drawn.
 */
export function enhanceEveryPage(root: Document): void {
	enhance(root);

	root.defaultView?.addEventListener("rmx:navigation", (event) => {
		void event.finished.then(
			(ended) => {
				if (!ended.aborted) enhance(root);
			},
			() => {
				// The navigation failed: the page is the one that was enhanced.
			},
		);
	});
}
