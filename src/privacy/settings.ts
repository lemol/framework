/**
 * One line of wiring that puts a preset in force: `layerPrivacy(gdpr())`.
 * Every repository, snapshot and tagged store built under it reads its
 * settings, through the `PrivacySettings` tag in `core`, and is held to the
 * preset when it is built.
 */
import {
	type BoundProtection,
	claimPrivacyStores,
	makePrivacySettings,
	PolicyViolation,
	type PresetSetting,
	type Preset,
	PrivacySettings,
	type Protection,
	releasePrivacyStores,
	type ProtectionTarget,
} from "@lemol/framework/core";
import { Context, Effect, Layer, Option } from "effect";
import { encrypted } from "./encrypted";
import { BatchSubjectKeys, SubjectKeys, SyncSubjectKeys } from "./keys";
import { makeReader } from "./reader";

/**
 * `encrypted()` with the keys it reads already in hand, so a store that
 * takes it from the preset needs nothing it did not need before. Each face
 * is given the keys the layer was built with; what else it reads — the
 * access log — is the calling fiber's.
 */
const encryptedWith = (
	keys: Context.Context<SubjectKeys | SyncSubjectKeys | BatchSubjectKeys>,
): Protection<never> => {
	const base = encrypted();

	return {
		_tag: "Protection",
		name: "encrypted",
		bind: (target: ProtectionTarget): BoundProtection<never> => {
			const bound = base.bind(target) as unknown as Record<
				string,
				Effect.Effect<unknown, never, unknown> | undefined
			>;

			return Object.fromEntries(
				Object.entries(bound).map(([face, effect]) => [
					face,
					effect === undefined
						? undefined
						: Effect.provideContext(effect, keys as Context.Context<unknown>),
				]),
			) as unknown as BoundProtection<never>;
		},
	};
};

/**
 * Put a preset in force: every repository, snapshot and tagged store built
 * under this layer takes its protection and its retention rule from it,
 * where the place states none of its own, and is held to it when it is
 * built. The protection it turns on is `encrypted()`, with the keys this
 * layer is given: provide `SubjectKeys` under it, with `SyncSubjectKeys`
 * for synchronous SQLite and `BatchSubjectKeys` for D1, libSQL and the
 * other asynchronous SQLite stores — `layerSqliteSubjectKeys` and
 * `layerSqliteAsyncSubjectKeys` provide both. A store whose face needs a
 * key service the layer was not given is refused when it is built, naming
 * the source and the preset. A place that keeps its values apart says so
 * with its own `protect: keptApart()`.
 *
 * A place that breaks the preset — a protection it does not accept,
 * `unprotected()`, a forbidden category in any schema, a retention rule
 * under its minimum or other than the preset's, a rule of the preset's own
 * over the sources built so far — dies with `PolicyViolation`, each finding
 * naming the source, the path and the clause, so the application fails at
 * start. So does a source with a declared field built outside this layer
 * on a database handle it is in force for: one this layer is built with,
 * or one a source under it is built on, for as long as this layer is
 * in force. With no `layerPrivacy`, nothing changes.
 *
 * A preset serves its regime's clauses; it does not make an application
 * compliant.
 */
export const layerPrivacy = (
	preset: Preset,
): Layer.Layer<PrivacySettings, never, SubjectKeys> =>
	Layer.effect(
		PrivacySettings,
		Effect.gen(function* () {
			const context =
				(yield* Effect.context<SubjectKeys>()) as Context.Context<unknown>;

			const keys = Context.pick(
				SubjectKeys,
				SyncSubjectKeys,
				BatchSubjectKeys,
			)(context) as Context.Context<
				SubjectKeys | SyncSubjectKeys | BatchSubjectKeys
			>;

			const has = (tag: typeof SyncSubjectKeys | typeof BatchSubjectKeys) =>
				Option.isSome(Context.getOption(context, tag as never));

			const protection = encryptedWith(keys);

			const settings = makePrivacySettings(preset, {
				apply: (name) => (name === "encrypted" ? protection : undefined),
				// A consumer opens every form the preset accepts: encrypted with
				// these keys, kept apart with the values table where it runs.
				read: (names, unavailable) =>
					makeReader(names, protection, unavailable),
				lacks: (name, face) => {
					if (name !== "encrypted") return undefined;

					if (face === "syncTransform" && !has(SyncSubjectKeys)) {
						return "SyncSubjectKeys, which a synchronous SQLite store reads (layerSqliteSubjectKeys provides it)";
					}

					if (face === "batchTransform" && !has(BatchSubjectKeys)) {
						return "BatchSubjectKeys, which an asynchronous SQLite store reads (layerSqliteAsyncSubjectKeys provides it)";
					}

					return undefined;
				},
			});

			// Every handle this layer is built with is held to the preset, as
			// is each a place under it is built on, until the layer is
			// released: a source built on one outside the layer is refused.
			yield* Effect.addFinalizer(() =>
				Effect.sync(() => releasePrivacyStores(settings)),
			);

			const outside = claimPrivacyStores(settings, context.mapUnsafe.values());

			if (outside.length > 0) {
				return yield* Effect.die(new PolicyViolation(outside));
			}

			return settings;
		}),
	);

/**
 * The settings in force and where each came from: the preset, by its own
 * name (`gdpr`, `gdpr + pciDss`, or an application's own); an option its
 * caller chose; a decision in `combine`; or an override, with its place
 * and, where it weakens the preset, its reason.
 */
export const describePrivacy = (): Effect.Effect<
	ReadonlyArray<PresetSetting>,
	never,
	PrivacySettings
> =>
	Effect.map(Effect.service(PrivacySettings), (settings) =>
		settings.describe(),
	);
