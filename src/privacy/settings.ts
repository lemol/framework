/**
 * One line of wiring that puts a preset in force: `layerPrivacy(gdpr())`.
 * Every repository, snapshot and tagged store built under it reads its
 * settings, through the `PrivacySettings` tag in `core`, and is held to the
 * preset when it is built.
 */
import {
	type BoundProtection,
	makePrivacySettings,
	type PresetSetting,
	type Preset,
	PrivacySettings,
	type Protection,
	type ProtectionTarget,
} from "@lemol/framework/core";
import { Context, Effect, Layer } from "effect";
import { encrypted } from "./encrypted";
import { BatchSubjectKeys, SubjectKeys, SyncSubjectKeys } from "./keys";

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
 * `layerSqliteAsyncSubjectKeys` provide both. A place that keeps its
 * values apart says so with its own `protect: keptApart()`.
 *
 * A place that breaks the preset — a protection it does not accept,
 * `unprotected()`, a forbidden category in any schema, a retention rule
 * under its minimum, a rule of the preset's own — dies with
 * `PolicyViolation`, each finding naming the source, the path and the
 * clause, so the application fails at start. With no `layerPrivacy`,
 * nothing changes.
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
			const context = yield* Effect.context<SubjectKeys>();
			const keys = Context.pick(
				SubjectKeys,
				SyncSubjectKeys,
				BatchSubjectKeys,
			)(context as Context.Context<unknown>) as Context.Context<
				SubjectKeys | SyncSubjectKeys | BatchSubjectKeys
			>;

			const protection = encryptedWith(keys);

			return makePrivacySettings(preset, {
				apply: (name) => (name === "encrypted" ? protection : undefined),
			});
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
