import type { Effect } from "effect";
import { type InspectAction, describeActions, runAction } from "./actions";
import type { Recording, SystemDescription } from "./contract";

/**
 * A running system, read over HTTP: what it declares, and a recording of it
 * as it now stands. What it answers is what `describeSystem` and an
 * `exportRecording` return — masked unless the application chose otherwise
 * when it built the effect it passes here. It only reads, unless the
 * application passes it actions: then each can be asked for by name, and
 * nothing else can.
 *
 * @module inspect/handler
 */

/** What the handler reads. The recording is run again for every answer. */
export interface InspectedSystem<E = never, R = never> {
	readonly description: SystemDescription;
	readonly recording: Effect.Effect<Recording, E, R>;
}

/** Whatever runs the recording's effect: a `ManagedRuntime` is one. */
export interface InspectRuntime<R> {
	readonly runPromise: <A, E>(effect: Effect.Effect<A, E, R>) => Promise<A>;
}

export interface InspectHandlerOptions<R = never> {
	/**
	 * What a caller may do beside reading, by name. None by default, and none
	 * should be passed for a store that is not a playground's: whoever reaches
	 * the handler can ask for every one of them.
	 */
	readonly actions?: Readonly<Record<string, InspectAction<R>>> | undefined;
	/** The path the handler is mounted under; the root by default. */
	readonly basePath?: string | undefined;
	/** How often an open stream reads the store again; one second by default. */
	readonly pollMillis?: number | undefined;
	/**
	 * How long an open stream stays silent before it sends a comment line, so
	 * that a server or a proxy with an idle timeout keeps it; five seconds by
	 * default.
	 */
	readonly heartbeatMillis?: number | undefined;
	/**
	 * An origin allowed to read from a browser on another host. Nobody by
	 * default: a recording is a system's data even when it is masked.
	 */
	readonly allowOrigin?: string | undefined;
}

/** What a stream sends when the recording has changed. */
export interface InspectRevision {
	/** Changes whenever anything in the recording does. */
	readonly revision: string;
	readonly events: number;
	/** The last position an event holds. */
	readonly tip: number;
}

const fingerprint = (text: string): string => {
	let hash = 0x811c9dc5;

	for (let index = 0; index < text.length; index++) {
		hash ^= text.charCodeAt(index);
		hash = Math.imul(hash, 0x01000193);
	}

	return (hash >>> 0).toString(16).padStart(8, "0");
};

/** Where a recording stands, in a few bytes: enough to know it moved. */
export const revisionOf = (recording: Recording): InspectRevision => {
	let events = 0;
	let tip = 0;

	for (const entry of recording.entries) {
		if (entry.kind === "event") {
			events += 1;
			tip = Math.max(tip, entry.position);
		}
	}

	// A consumer's entry is stamped with when it was read, which is not
	// something that happened: left in, no two reads would ever agree.
	const standing = recording.entries.map((entry) =>
		entry.kind === "consumer" ? { ...entry, at: "" } : entry,
	);

	return {
		revision: fingerprint(JSON.stringify(standing)),
		events,
		tip,
	};
};

/**
 * The entries a reader who holds the log through `after` has yet to see: the
 * events past it, and everything that is not an event, since a consumer's
 * place or a subject's standing is how things are now, not a line in the log.
 */
export const entriesAfter = (
	recording: Recording,
	after: number,
): Recording => ({
	...recording,
	entries: recording.entries.filter(
		(entry) => entry.kind !== "event" || entry.position > after,
	),
});

/**
 * A web-standard handler over a running system:
 *
 * - `GET /description`: the `SystemDescription`.
 * - `GET /recording`: the `Recording` as it now stands; with `?after=N`, only
 *   what a reader who holds the log through position `N` has yet to see.
 * - `GET /bundle`: both, as the bundle a viewer opens.
 * - `GET /stream`: server-sent events, one `revision` whenever the recording
 *   has changed, and one at once; a comment line when it has been silent.
 *
 * With `actions`:
 *
 * - `GET /actions`: what can be asked for, and the fields each asks.
 * - `POST /actions/<name>`, a JSON body `{ input, dryRun }`: the outcome —
 *   `done` with a result, `refused` with the failure's tag, or `invalid`.
 *
 * It mounts wherever a `fetch` handler does. Without actions it changes
 * nothing: any other method is refused. A failure of the store answers 500
 * with no detail. A `POST` must be JSON and, when a browser sent it, from
 * the handler's own origin or the one `allowOrigin` names.
 */
export const inspectHandler = <E, R>(
	system: InspectedSystem<E, R>,
	runtime: InspectRuntime<R>,
	options: InspectHandlerOptions<R> = {},
): ((request: Request) => Promise<Response>) => {
	const base = (options.basePath ?? "").replace(/\/+$/, "");
	const pollMillis = Math.max(50, options.pollMillis ?? 1000);
	const heartbeatMillis = Math.max(50, options.heartbeatMillis ?? 5000);

	const cors: Record<string, string> =
		options.allowOrigin === undefined
			? {}
			: { "access-control-allow-origin": options.allowOrigin, vary: "origin" };

	const json = (value: unknown): Response =>
		new Response(JSON.stringify(value), {
			headers: {
				"content-type": "application/json; charset=utf-8",
				"cache-control": "no-store",
				...cors,
			},
		});

	const refused = (status: number, message: string, headers = {}): Response =>
		new Response(message, {
			status,
			headers: {
				"content-type": "text/plain; charset=utf-8",
				...cors,
				...headers,
			},
		});

	const record = (): Promise<Recording> => runtime.runPromise(system.recording);

	const stream = (request: Request): Response => {
		const encoder = new TextEncoder();
		let timer: ReturnType<typeof setInterval> | undefined;
		let last = "";
		let sentAt = Date.now();

		const stop = () => {
			if (timer !== undefined) clearInterval(timer);

			timer = undefined;
		};

		const body = new ReadableStream<Uint8Array>({
			start(controller) {
				const tick = async () => {
					try {
						const revision = revisionOf(await record());

						if (revision.revision === last) {
							if (Date.now() - sentAt >= heartbeatMillis) {
								sentAt = Date.now();
								controller.enqueue(encoder.encode(": still here\n\n"));
							}

							return;
						}

						last = revision.revision;
						sentAt = Date.now();

						controller.enqueue(
							encoder.encode(
								`event: revision\ndata: ${JSON.stringify(revision)}\n\n`,
							),
						);
					} catch {
						// The store could not be read this time: say so and keep the
						// stream, since the next read may succeed.
						controller.enqueue(
							encoder.encode("event: unreadable\ndata: {}\n\n"),
						);
					}
				};

				void tick();
				timer = setInterval(() => void tick(), pollMillis);

				request.signal.addEventListener("abort", () => {
					stop();

					try {
						controller.close();
					} catch {
						// Already closed by the reader.
					}
				});
			},
			cancel: stop,
		});

		return new Response(body, {
			headers: {
				"content-type": "text/event-stream; charset=utf-8",
				"cache-control": "no-store",
				...cors,
			},
		});
	};

	const act = async (
		request: Request,
		url: URL,
		route: string,
		actions: Readonly<Record<string, InspectAction<R>>>,
	): Promise<Response> => {
		const name = route.startsWith("/actions/")
			? decodeURIComponent(route.slice("/actions/".length))
			: "";

		const action = Object.hasOwn(actions, name) ? actions[name] : undefined;

		if (action === undefined) return refused(404, "Not found");

		// A page on another site can make a browser post a form, but not JSON
		// without asking first, and not without saying where it came from.
		const origin = request.headers.get("origin");

		if (
			origin !== null &&
			origin !== url.origin &&
			origin !== options.allowOrigin
		) {
			return refused(403, "Not from this origin");
		}

		if (
			!(request.headers.get("content-type") ?? "").includes("application/json")
		) {
			return refused(415, "An action is asked for in JSON");
		}

		let body: { readonly input?: unknown; readonly dryRun?: unknown };

		try {
			body = (await request.json()) as typeof body;
		} catch {
			return refused(400, "The body is not JSON");
		}

		try {
			const outcome = await runtime.runPromise(
				runAction(action, {
					input: body?.input,
					dryRun: body?.dryRun === true,
				}),
			);

			return json(outcome);
		} catch {
			return refused(500, "The action could not be run");
		}
	};

	return async (request) => {
		const url = new URL(request.url);

		if (!url.pathname.startsWith(`${base}/`)) {
			return refused(404, "Not found");
		}

		const route = url.pathname.slice(base.length);
		const actions = options.actions;

		if (request.method === "POST" && actions !== undefined) {
			return act(request, url, route, actions);
		}

		if (request.method !== "GET") {
			return refused(405, "The inspector only reads", { allow: "GET" });
		}

		try {
			if (route === "/description") return json(system.description);

			if (route === "/recording") {
				const after = url.searchParams.get("after");
				const recording = await record();

				if (after === null) return json(recording);

				const position = Number(after);

				if (!Number.isSafeInteger(position) || position < 0) {
					return refused(400, "after is a position: a whole number, 0 or more");
				}

				return json(entriesAfter(recording, position));
			}

			if (route === "/bundle") {
				return json({
					description: system.description,
					recordings: [await record()],
				});
			}

			if (route === "/stream") return stream(request);

			if (route === "/actions" && actions !== undefined) {
				return json({ actions: describeActions(actions) });
			}
		} catch {
			return refused(500, "The store could not be read");
		}

		return refused(404, "Not found");
	};
};
