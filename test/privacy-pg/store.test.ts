import { describe } from "bun:test";
import {
	installPgSubjectKeys,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { Layer } from "effect";
import { makePgFixture, pgAvailable, pgDrivers } from "../support/pg";
import { runSubjectKeysSuite, wrapLayer } from "../support/subject-keys-suite";

describe.skipIf(!pgAvailable)("the Postgres wrapped-key store", () => {
	for (const driver of pgDrivers) {
		runSubjectKeysSuite(`postgres on ${driver}`, async () => {
			const pg = await makePgFixture({ driver });

			await pg.run(installPgSubjectKeys());

			return {
				nodes: (count, wrap = wrapLayer) =>
					Promise.all(
						Array.from({ length: count }, () =>
							pg.node(
								layerPgSubjectKeys({ cacheFor: "1 second" }).pipe(
									Layer.provideMerge(wrap),
								),
							),
						),
					),
				teardown: () => pg.teardown(),
			};
		});
	}
});
