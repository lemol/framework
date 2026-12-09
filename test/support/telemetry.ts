import {
	Cause,
	Effect,
	Layer,
	type LogLevel,
	Logger,
	Metric,
	Option,
	Tracer,
} from "effect";

export interface RecordedLog {
	readonly level: LogLevel.LogLevel;
	readonly message: string;
	readonly cause: string;
}

/**
 * A tracer that keeps every span, a metric registry of its own and a logger
 * that keeps every line, to provide to a program and inspect afterwards.
 */
export interface Telemetry {
	readonly layer: Layer.Layer<never>;
	readonly spans: ReadonlyArray<Tracer.NativeSpan>;
	readonly logs: ReadonlyArray<RecordedLog>;
	/** The spans of one name, in the order they started. */
	readonly named: (name: string) => ReadonlyArray<Tracer.NativeSpan>;
	/** A counter's count or a gauge's value, for one set of attributes; 0 when never recorded. */
	readonly value: (
		metric: string,
		attributes?: Readonly<Record<string, string>>,
	) => number;
	/** Whether `ancestor` encloses `span`, however deep. */
	readonly within: (
		span: Tracer.AnySpan,
		ancestor: Tracer.NativeSpan,
	) => boolean;
}

export function makeTelemetry(): Telemetry {
	const spans: Array<Tracer.NativeSpan> = [];
	const logs: Array<RecordedLog> = [];
	const registry: Metric.MetricRegistry = new Map();

	const tracer = Tracer.make({
		span: (options) => {
			const span = new Tracer.NativeSpan(options);

			spans.push(span);

			return span;
		},
	});

	const logger = Logger.make<unknown, void>(({ logLevel, message, cause }) => {
		const parts = Array.isArray(message) ? message : [message];

		logs.push({
			level: logLevel,
			message: parts.map(String).join(" "),
			cause: cause.reasons.length === 0 ? "" : Cause.pretty(cause),
		});
	});

	const layer = Layer.mergeAll(
		Layer.succeed(Tracer.Tracer, tracer),
		Layer.succeed(Metric.MetricRegistry, registry),
		Logger.layer([logger]),
	);

	const value = (
		metric: string,
		attributes: Readonly<Record<string, string>> = {},
	): number => {
		const snapshots = Effect.runSync(
			Effect.provideService(Metric.snapshot, Metric.MetricRegistry, registry),
		);

		const wanted = Object.entries(attributes);

		const found = snapshots.find(
			(snapshot) =>
				snapshot.id === metric &&
				wanted.every(
					([key, expected]) => snapshot.attributes?.[key] === expected,
				) &&
				Object.keys(snapshot.attributes ?? {}).length === wanted.length,
		);

		if (found === undefined) return 0;

		const state = found.state as {
			readonly count?: unknown;
			readonly value?: unknown;
		};

		return Number(state.count ?? state.value ?? 0);
	};

	const within = (
		span: Tracer.AnySpan,
		ancestor: Tracer.NativeSpan,
	): boolean => {
		let current: Tracer.AnySpan | undefined = span;

		while (current?._tag === "Span") {
			const parent: Tracer.AnySpan | undefined = Option.getOrUndefined(
				current.parent,
			);

			if (parent === ancestor) return true;

			current = parent;
		}

		return false;
	};

	return {
		layer,
		spans,
		logs,
		named: (name) => spans.filter((span) => span.name === name),
		value,
		within,
	};
}
