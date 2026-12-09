import {
	layerMemorySubjectKeyStore,
	layerSubjectKeys,
} from "@lemol/framework/privacy";
import { Effect, Layer, ManagedRuntime } from "effect";
import {
	type KeysNode,
	runSubjectKeysSuite,
	wrapLayer,
} from "../support/subject-keys-suite";

// One store, shared by every node: each node builds its own `SubjectKeys`,
// so its cache is its own, as on separate instances.
runSubjectKeysSuite("memory", async () => {
	const store = await Effect.runPromise(
		Effect.scoped(Layer.build(layerMemorySubjectKeyStore())),
	);

	const shared = Layer.succeedContext(store);
	const runtimes: Array<ManagedRuntime.ManagedRuntime<any, any>> = [];

	return {
		nodes: async (count, wrap = wrapLayer) =>
			Array.from({ length: count }, (): KeysNode => {
				const runtime = ManagedRuntime.make(
					layerSubjectKeys({ cacheFor: "1 second" }).pipe(
						Layer.provideMerge(Layer.merge(wrap, shared)),
					),
				);

				runtimes.push(runtime);

				return { run: (effect) => runtime.runPromise(effect) };
			}),
		teardown: async () => {
			await Promise.all(runtimes.map((runtime) => runtime.dispose()));
		},
	};
});
