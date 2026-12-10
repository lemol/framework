/**
 * Presets for three regimes, each written with `definePreset` and nothing
 * an application cannot use. A preset is named by its regime because each of
 * its settings serves one of that regime's clauses. It certifies nothing:
 * the guide lists what each regime asks that no setting can provide.
 *
 * A preset changes with the package: when a rule changes, so does the preset,
 * in a release whose version and changelog say so.
 */
import {
	definePreset,
	type Preset,
	type RetentionDuration,
	type RetentionRule,
} from "@lemol/framework/core";

export interface GdprOptions {
	/**
	 * Whether `forget` also overwrites the subject's stored values, after its
	 * transaction, in batches. On by default; off leaves the ciphertext with
	 * its key destroyed.
	 */
	readonly scrub?: boolean | undefined;
	/** The retention rule given to a declared source that states none. */
	readonly retention?: RetentionRule | undefined;
}

/**
 * What the GDPR asks of the framework: every declared field protected,
 * encrypted unless a source keeps it apart (Art. 32(1)(a)); safe failure
 * text (Art. 5(1)(f)) and hashed aggregate ids in spans (Art. 25(1)) for
 * consumers of declared sources; a `forget` hook on their projections and
 * erasure allowed, and scrubbed (Art. 17(1)); a retention rule on every
 * declared source (Art. 5(1)(e)); export on (Art. 15(3), 20(1)).
 */
export const gdpr = (options: GdprOptions = {}): Preset =>
	definePreset({
		name: "gdpr",
		protection: { value: "either", clause: "GDPR Art. 32(1)(a)" },
		failureText: { value: "safe", clause: "GDPR Art. 5(1)(f)" },
		retention: {
			required: { value: true, clause: "GDPR Art. 5(1)(e)" },
			...(options.retention === undefined
				? {}
				: {
						rule: {
							value: options.retention,
							clause: "GDPR Art. 5(1)(e)",
							from: "option",
						},
					}),
		},
		erasure: { value: "allowed", clause: "GDPR Art. 17(1)" },
		spans: { value: "hashed", clause: "GDPR Art. 25(1)" },
		forgetHook: { value: "required", clause: "GDPR Art. 17(1)" },
		scrub: {
			value: options.scrub ?? true,
			clause: "GDPR Art. 17(1)",
			from: options.scrub === undefined ? "preset" : "option",
		},
		export: { value: true, clause: "GDPR Art. 15(3), 20(1)" },
	});

export interface HipaaOptions {
	/**
	 * The least time health data is kept. Required: six years is HIPAA's rule
	 * for documentation, and a medical record's is set by state law, so the
	 * preset supplies none.
	 */
	readonly keepAtLeast: RetentionDuration;
	/** Purposes that are emergency access, always recorded. `emergency` by default. */
	readonly emergencyPurposes?: ReadonlyArray<string> | undefined;
}

/**
 * What the HIPAA Security and Privacy Rules ask of the framework, for the
 * `health` category: encrypted (45 CFR 164.312(a)(2)(iv)); reads recorded
 * (164.312(b)) and refused without a declared reader (164.312(a)(1));
 * emergency access always recorded (164.312(a)(2)(ii)); safe failure text
 * (164.502(b)); kept for the caller's chosen minimum and erasure deferred
 * during it; correction as a new event supports amendment (164.526); every dispatch naming its actor (164.312(b)); the log
 * sealed (164.312(c)(1)).
 */
export const hipaa = (options: HipaaOptions): Preset => {
	if (options?.keepAtLeast === undefined) {
		throw new RangeError(
			"invalid preset: hipaa takes keepAtLeast, the least time health data is kept; there is no one right period, so the preset supplies none",
		);
	}

	return definePreset({
		name: "hipaa",
		categories: {
			health: {
				protection: {
					value: "encrypted",
					clause: "HIPAA 45 CFR 164.312(a)(2)(iv)",
				},
				reads: { value: "recorded", clause: "HIPAA 45 CFR 164.312(b)" },
				failureText: { value: "safe", clause: "HIPAA 45 CFR 164.502(b)" },
				retention: {
					required: {
						value: true,
					},
					minimum: {
						value: options.keepAtLeast,
						from: "option",
					},
				},
				erasure: "deferred",
			},
		},
		reader: { value: "required", clause: "HIPAA 45 CFR 164.312(a)(1)" },
		emergencyPurposes: {
			value: options.emergencyPurposes ?? ["emergency"],
			clause: "HIPAA 45 CFR 164.312(a)(2)(ii)",
			from: options.emergencyPurposes === undefined ? "preset" : "option",
		},
		correction: { value: "new-event", clause: "HIPAA 45 CFR 164.526" },
		actor: { value: "required", clause: "HIPAA 45 CFR 164.312(b)" },
		log: { value: "sealed", clause: "HIPAA 45 CFR 164.312(c)(1)" },
	});
};

export interface PciDssOptions {
	/** The categories that hold a card number. `card-number` by default. */
	readonly cardCategories?: ReadonlyArray<string> | undefined;
}

/**
 * What PCI DSS v4.0 asks of the framework: a card number always protected,
 * with the framework's encrypted, kept-apart or keyed-hash names contributing
 * to protection (3.5.1); security codes and track
 * data stored in no schema (3.3.1.1, 3.3.1.2); reads of card numbers
 * recorded (10.2.1.1) and kept twelve months (10.5.1); safe failure text
 * (3.4.1); the log sealed (10.3.4). Separate storage alone does not render
 * PAN unreadable; keyed hashing must cover the entire PAN with appropriate key
 * management. These names alone do not establish those requirements.
 */
export const pciDss = (options: PciDssOptions = {}): Preset => {
	const cards = options.cardCategories ?? ["card-number"];
	const from = options.cardCategories === undefined ? "preset" : "option";

	return definePreset({
		name: "pciDss",
		categories: {
			...Object.fromEntries(
				cards.map((category) => [
					category,
					{
						protection: {
							value: ["encrypted", "kept-apart", "keyed-hash"],
							clause: "PCI DSS 3.5.1",
							from,
						},
						reads: { value: "recorded", clause: "PCI DSS 10.2.1.1", from },
						failureText: { value: "safe", clause: "PCI DSS 3.4.1", from },
					},
				]),
			),
			"card-verification": {
				forbidden: { value: true, clause: "PCI DSS 3.3.1.2" },
			},
			"track-data": { forbidden: { value: true, clause: "PCI DSS 3.3.1.1" } },
		},
		keepReads: { value: "12 months", clause: "PCI DSS 10.5.1" },
		log: { value: "sealed", clause: "PCI DSS 10.3.4" },
	});
};
