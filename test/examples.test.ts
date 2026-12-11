import { describe, expect, it } from "bun:test";
import { SQL } from "bun";
import { pgAvailable, pgUrl } from "./support/pg";

/**
 * Every example checks its own outcome and exits non-zero when it is not what
 * it promises, so running them is the test.
 */
const run = async (path: string, env: Record<string, string> = {}) => {
	const child = Bun.spawn(["bun", path], {
		env: { ...process.env, DATABASE_URL: pgUrl, ...env },
		stdout: "pipe",
		stderr: "pipe",
	});

	const [stdout, stderr, exitCode] = await Promise.all([
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
		child.exited,
	]);

	return { stdout, output: `${stdout}\n${stderr}`, exitCode };
};

let runs = 0;

/**
 * A Postgres example, in a schema of its own name suffixed for this run and
 * dropped after it: another checkout running the same example on the same
 * database would otherwise drop the schema under it.
 */
const runOnPg = async (path: string, schema: string, driver: string) => {
	runs += 1;

	const suffix = `run${process.pid}_${runs}`;

	try {
		return await run(path, {
			PG_DRIVER: driver,
			EXAMPLE_SCHEMA_SUFFIX: suffix,
		});
	} finally {
		const sql = new SQL(pgUrl);

		try {
			await sql.unsafe(`DROP SCHEMA IF EXISTS "${schema}_${suffix}" CASCADE`);
		} finally {
			await sql.close();
		}
	}
};

describe("examples", () => {
	it.each(["bun", "node"])(
		"sqlite-forget runs on the %s driver",
		async (driver) => {
			const result = await run("examples/sqlite-forget/main.ts", {
				SQLITE_DRIVER: driver,
			});

			expect(result.output).toContain(
				"forgotten customer erased; other customer intact",
			);
			expect(result.exitCode).toBe(0);
		},
		30_000,
	);

	it.each(["bun", "node"])(
		"sqlite-monolith runs on the %s driver",
		async (driver) => {
			const result = await run("examples/sqlite-monolith/main.ts", {
				SQLITE_DRIVER: driver,
			});

			expect(result.output).toContain("rebuilt from 5 events");
			expect(result.output).toContain("reads, 0 of them empty");
			expect(result.output).toContain(
				"rebuilt without the archived account: alice, bob, erin",
			);
			expect(result.output).toContain("dave still loads: closed at version 4");
			expect(result.output).toContain(
				"erin: load StreamDeleted, write StreamDeleted",
			);
			expect(result.exitCode).toBe(0);
		},
		30_000,
	);

	it.each(["bun", "node"])(
		"sqlite-boundaries runs on the %s driver",
		async (driver) => {
			const result = await run("examples/sqlite-boundaries/main.ts", {
				SQLITE_DRIVER: driver,
			});

			expect(result.output).toContain(
				"one commits, the other: AppendConditionFailed",
			);
			expect(result.output).toContain(
				"exactly one ana; bob takes algebra, logic",
			);
			expect(result.exitCode).toBe(0);
		},
		30_000,
	);

	it.each(["bun", "node"])(
		"sqlite-live runs on the %s driver",
		async (driver) => {
			const result = await run("examples/sqlite-live/main.ts", {
				SQLITE_DRIVER: driver,
				INSPECT_SERVE: "",
			});

			expect(result.output).toContain("tip 3, then tip 5");
			expect(result.output).toContain(
				"read while running; nothing written through the endpoint",
			);
			expect(result.exitCode).toBe(0);
		},
		30_000,
	);

	it.each(["bun", "node"])(
		"sqlite-campus runs on the %s driver",
		async (driver) => {
			const result = await run("examples/sqlite-campus/main.ts", {
				SQLITE_DRIVER: driver,
				INSPECT_SERVE: "",
			});

			expect(result.output).toContain(
				"u-1 as ana: done; u-2 as ana: UsernameTaken",
			);
			expect(result.output).toContain(
				"played with: every rule as the application decides it",
			);
			expect(result.exitCode).toBe(0);
		},
		30_000,
	);

	it.each(["bun", "node"])(
		"sqlite-playground runs on the %s driver",
		async (driver) => {
			const result = await run("examples/sqlite-playground/main.ts", {
				SQLITE_DRIVER: driver,
				INSPECT_SERVE: "",
			});

			expect(result.output).toContain("verified sound, then broken: altered");
			expect(result.output).toContain("one step: 1 entry; another: 1");
			expect(result.output).toContain(
				"cut at 3: 3 events, then 4 after a withdrawal (done)",
			);
			expect(result.output).toContain(
				"played with: every action through the application's own services",
			);
			expect(result.exitCode).toBe(0);
		},
		30_000,
	);

	it.each(["bun", "node"])(
		"sqlite-tracing runs on the %s driver",
		async (driver) => {
			const result = await run("examples/sqlite-tracing/main.ts", {
				SQLITE_DRIVER: driver,
			});

			expect(result.output).toContain("south: 4 spans, 0 with aggregate.id");
			expect(result.output).toContain("spans naming ada@example.org: 0");
			expect(result.output).toContain(
				"each store kept its own policy; the key held after it was cleared",
			);
			expect(result.exitCode).toBe(0);
		},
		30_000,
	);

	it("specs tests the bank with no event store", async () => {
		const result = await run("examples/specs/main.ts");

		expect(result.output).toContain("Alice (alice): 70, Bob (bob): 30");
		expect(result.exitCode).toBe(0);
	}, 30_000);

	it("d1-worker runs on the Workers runtime", async () => {
		const result = await run("examples/d1-worker/main.ts");

		expect(result.output).toContain("told to retry (409)");
		expect(result.output).toContain("exactly one registers");
		expect(result.output).toContain(
			"forgotten customer erased; other customer intact",
		);
		expect(result.exitCode).toBe(0);
	}, 60_000);

	it("libsql runs the bank on a local file", async () => {
		const result = await run("examples/libsql/main.ts");

		expect(result.output).toContain("told to retry");
		expect(result.output).toContain("exactly one registers");
		expect(result.output).toContain("rebuilt from 8 events");
		expect(result.exitCode).toBe(0);
	}, 30_000);

	it("do-worker runs on the Workers runtime", async () => {
		const result = await run("examples/do-worker/main.ts");

		expect(result.output).toContain(
			"Alice: 70 (peak 100, 2 moves), Bob: 30 (peak 30, 1 moves)",
		);
		expect(result.output).toContain("Carol: 250 (peak 250, 1 moves)");
		expect(result.output).toContain("north rebuilt from 5 events");
		expect(result.exitCode).toBe(0);
	}, 60_000);

	describe.skipIf(!pgAvailable)("on Postgres", () => {
		// Each works in a schema of its own name, suffixed for the run.
		for (const driver of ["effect", "bun"]) {
			it(`pg-monolith runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-monolith/main.ts",
					"example_pg_monolith",
					driver,
				);

				expect(result.output).toContain("17 events in the log");
				expect(result.output).toContain("application forgotten-begin");
				expect(result.output).toContain(
					"rebuilt without the archived account: alice, bob, erin",
				);
				expect(result.output).toContain(
					"dave still loads: closed at version 4",
				);
				expect(result.output).toContain(
					"erin: load StreamDeleted, write StreamDeleted",
				);
				expect(result.exitCode).toBe(0);
			}, 60_000);

			it(`pg-playground runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-playground/main.ts",
					"example_pg_playground",
					driver,
				);

				expect(result.output).toContain(
					"a step: processed, 1 timeout waiting; another: 2; a third: idle",
				);
				expect(result.output).toContain(
					"the log: OrderPlaced, OrderPlaced, OrderPaid, OrderCancelled",
				);
				expect(result.output).toContain("paused: paused; resumed: processed");
				expect(result.exitCode).toBe(0);
			}, 60_000);

			it(`pg-distributed runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-distributed/main.ts",
					"example_pg_distributed",
					driver,
				);

				expect(result.output).toContain("mail delivered to: Alice, Bob");
				expect(result.output).toContain(
					"paid order's timeout withdrawn; unpaid order cancelled once, by one node",
				);
				expect(result.output).toContain("old key pruned");
				expect(result.output).toContain("queue rows: none");
				expect(result.output).toContain(
					"Deposited by agent-7 for customer-grace: onboarding (contract)",
				);
				expect(result.exitCode).toBe(0);
			}, 90_000);

			it(`pg-boundaries runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-boundaries/main.ts",
					"example_pg_boundaries",
					driver,
				);

				expect(result.output).toContain(
					"one commits, the other: AppendConditionFailed",
				);
				expect(result.output).toContain(
					"exactly one ana; bob takes algebra, logic",
				);
				expect(result.exitCode).toBe(0);
			}, 60_000);

			it(`pg-parking runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-parking/main.ts",
					"example_pg_parking",
					driver,
				);

				expect(result.output).toContain("carol waits with 2 events");
				expect(result.output).toContain("alice 110, bob 220, carol 100080");
				expect(result.output).toContain(
					'failure-text at parked_balances: "full", because',
				);
				expect(result.output).toContain(
					'spans.aggregate-id at Account: "plain", because',
				);
				expect(result.exitCode).toBe(0);
			}, 60_000);

			it(`pg-forget runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-forget/main.ts",
					"example_pg_forget",
					driver,
				);

				expect(result.output).toContain(
					"rewrapped 2 keys from master-1 to master-2",
				);
				expect(result.output).toContain("plaintext in store: false");
				expect(result.output).toContain(
					"directory, in the same transaction: cust-2 (Bob Marley, bob+2@example.com)",
				);
				expect(result.output).toContain(
					"mailing list, at the marker: cust-2 (bob+2@example.com)",
				);
				expect(result.output).toContain(
					"a second claim, spelt another way, is refused: EmailTaken; address stored: false",
				);
				expect(result.output).toContain(
					"cust-4 forgotten, tags deleted: 1, address in any table: false; claimed again by cust-5: true",
				);
				expect(result.output).toContain(
					"cust-1 loads erased: (, erased@invalid.example) at v3",
				);
				expect(result.output).toContain(
					"a new email for cust-1 is refused: SubjectForgotten",
				);
				expect(result.output).toContain("open: 0, met: cust-1, remaining: 0");
				expect(result.output).toContain(
					"rebuilt mailing list: cust-2 (bob+2@example.com)",
				);
				expect(result.exitCode).toBe(0);
			}, 60_000);

			it(`pg-kept-apart runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-kept-apart/main.ts",
					"example_pg_kept_apart",
					driver,
				);

				expect(result.output).toContain(
					"names or emails in the events table: none",
				);
				expect(result.output).toContain(
					"directory, in the same transaction: cust-1 (Ada King, alice+2@example.com), cust-2 (Bob Marley, bob+2@example.com)",
				);
				expect(result.output).toContain(
					"mailing list, at the marker: cust-1 (Ada King), cust-2 (Bob Marley)",
				);
				expect(result.output).toContain(
					"cust-1 loads corrected: Ada King (alice+2@example.com)",
				);
				expect(result.output).toContain(
					"cust-2 loads erased: (, erased@invalid.example) at v3",
				);
				expect(result.output).toContain("rows of cust-2 left: 0");
				expect(result.output).toContain(
					"rebuilt mailing list: cust-1 (Ada King)",
				);
				expect(result.output).toContain("old name in any table: false");
				expect(result.output).toContain(
					"new name in the events or snapshots: false",
				);
				expect(result.exitCode).toBe(0);
			}, 60_000);

			it(`pg-access runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-access/main.ts",
					"example_pg_access",
					driver,
				);

				expect(result.output).toContain(
					"a load outside withAccess is refused: AccessNotDeclared",
				);
				expect(result.output).toContain("accounting for pat-1: 4 reads");
				expect(result.output).toContain(
					"clerk-2 read the invoices read model for payment, on ward-3",
				);
				expect(result.output).toContain(
					"outside treatment, payment and operations: dr-9 read the chart (Patient pat-1) for emergency, break-glass, on ward-3",
				);
				expect(result.output).toContain("emergency reads to review: dr-9");
				expect(result.exitCode).toBe(0);
			});

			it(`pg-retention runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-retention/main.ts",
					"example_pg_retention",
					driver,
				);

				expect(result.output).toContain(
					"cus-2 asks early: deferred until 2027-01-01T00:00:00.000Z, restricted: restricted",
				);
				expect(result.output).toContain("cus-3 asks: OnHold (claim 2026-114)");
				expect(result.output).toContain("ledger: cus-2 deferred, cus-3 held");
				expect(result.output).toContain(
					"2028-01-01 sweep: forget-subject cus-1; cus-3 still reads Cy Coleridge",
				);

				// No name or email is ever in the clear; the hold reason is.
				for (const at of ["registered", "held", "released"]) {
					expect(result.output).toMatch(
						new RegExp(`scan ${at}: claim 2026-114 in [^\\n]*\\n`),
					);
				}

				expect(result.output).not.toMatch(
					/scan [a-z]+: [^\n]*(Achterberg|Brannigan|Coleridge|@example\.org)/,
				);
				expect(result.output).toContain("after release: forget-deferred cus-3");
				expect(result.output).toContain(
					"retention: swept by rule, deferred, held",
				);
				expect(result.exitCode).toBe(0);
			}, 60_000);

			it(`pg-gdpr runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-gdpr/main.ts",
					"example_pg_gdpr",
					driver,
				);

				expect(result.output).toContain(
					"names or emails in the events table: false",
				);
				expect(result.output).toContain(
					"refused: protection at Guest.name (GDPR Art. 32(1)(a))",
				);
				expect(result.output).toContain("forgotten; roster: Grace Hopper");
				expect(result.output).toContain(
					"ciphertext of mem-1 in the events table: false",
				);
				expect(result.output).toContain(
					"forget.scrub: true from preset, GDPR Art. 17(1)",
				);
				expect(result.output).toContain(
					"gdpr(): sealed, weakening refused at start, forgotten and scrubbed",
				);
				expect(result.exitCode).toBe(0);
			}, 60_000);

			it(`pg-hipaa runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-hipaa/main.ts",
					"example_pg_hipaa",
					driver,
				);

				expect(result.output).toContain(
					"refused: protection at Referral.diagnosis (HIPAA 45 CFR 164.312(a)(2)(iv))",
				);
				expect(result.output).toContain(
					"with no actor: refused, naming 164.312(b): true",
				);
				expect(result.output).toContain("diagnosis in the events table: false");
				expect(result.output).toContain(
					"a load outside withAccess: AccessNotDeclared",
				);
				expect(result.output).toContain(
					"recorded: dr-7 for treatment, dr-9 for emergency (emergency)",
				);
				expect(result.output).toMatch(/within the six years\n\s+deferred/);
				expect(result.exitCode).toBe(0);
			}, 60_000);

			it(`pg-pci runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-pci/main.ts",
					"example_pg_pci",
					driver,
				);

				expect(result.output).toContain(
					"refused: forbidden-category at Checkout.cvv (PCI DSS 3.3.1.2)",
				);
				expect(result.output).toContain(
					"card number in any row of the events table: false",
				);
				expect(result.output).toContain(
					"refund of 42; recorded: clerk-5 for refund",
				);
				expect(result.output).toContain(
					'reads.keep: "12 months" from preset, PCI DSS 10.5.1',
				);
				expect(result.exitCode).toBe(0);
			}, 60_000);

			it(`pg-own-preset runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-own-preset/main.ts",
					"example_pg_own_preset",
					driver,
				);

				expect(result.output).toContain("combine refuses: erasure for health");
				expect(result.output).toContain(
					"refused: health-in-the-chart at Billing.diagnosis (s. 9(2))",
				);
				expect(result.output).toContain(
					"chart sealed: true; card kept apart: true",
				);
				expect(result.output).toContain("reads recorded: dr-7 for treatment");
				expect(result.output).toMatch(/deferred, as decided\n\s+deferred/);
				expect(result.output).toContain(
					'protection (health-card-number): ["kept-apart"] from provincial-health',
				);
				expect(result.exitCode).toBe(0);
			}, 60_000);

			it(`pg-tamper runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-tamper/main.ts",
					"example_pg_tamper",
					driver,
				);

				expect(result.output).toContain(
					"sound: 8 events in 2 seals, 1 not yet sealed",
				);
				expect(result.output).toContain(
					"a change past the last seal goes unseen: sound, 1 not yet sealed",
				);
				expect(result.output).toContain(
					"broken: altered, at bob's deposit of 50",
				);
				expect(result.output).toContain(
					"broken: missing, at carol's deposit of 70",
				);
				expect(result.exitCode).toBe(0);
			}, 60_000);

			it(`pg-adopt runs on the ${driver} driver`, async () => {
				const result = await runOnPg(
					"examples/pg-adopt/main.ts",
					"example_pg_adopt",
					driver,
				);

				expect(result.output).toContain("names in events before: true");
				expect(result.output).toContain(
					"adopted 8 events; stale: customers; left: 0",
				);
				expect(result.output).toContain(
					"concurrent dispatches: 6 succeeded, 0 failed",
				);
				expect(result.output).toContain(
					"names in events after: false; snapshots left: 0; rewrite records: 8",
				);
				expect(result.output).toContain(
					"rebuilt read model matches before: true",
				);
				expect(result.output).toContain(
					"redacted note: card in events: false; position and version kept: true",
				);
				expect(result.output).toContain(
					"cust-1 loads erased: (, erased@invalid.example) at v2; remaining: 0",
				);
				expect(result.output).toContain(
					"cust-2 intact: Bob Bramley (bob+2@example.com) at v3",
				);
				expect(result.exitCode).toBe(0);
			}, 60_000);
		}
	});
});
