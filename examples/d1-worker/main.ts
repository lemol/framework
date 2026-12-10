/**
 * Runs the worker beside this file on the Workers runtime, locally, with a
 * real D1 — Miniflare, the same thing `wrangler dev` uses — and talks to it
 * over HTTP.
 *
 *   bun examples/d1-worker/main.ts
 *
 * Shows: commands over HTTP, events and an inline read model committed in one
 * D1 batch, a refusal and a lost race as status codes, a read model caught up
 * exactly once by concurrent requests, a cron trigger, and a rebuild.
 */
import { randomBytes } from "node:crypto";
import { join } from "node:path";
import {
	type D1DatabaseLike,
	makeD1Database,
} from "@lemol/framework/eventstore-d1";
import { SqliteAsyncDatabase } from "@lemol/framework/eventstore-sqlite";
import { parseProtectedValue } from "@lemol/framework/privacy";
import { findSqliteAsyncValues } from "@lemol/framework/privacy-sqlite";
import { Effect } from "effect";
import { Miniflare } from "miniflare";
import { expectDescribed } from "../inspect";

// Whole names: a value as short as "Bob" can turn up in ciphertext by
// chance, and the bank's accounts below are Alice's and Bob's in the clear.
const ALICE = "Alice Liddell";
const BOB = "Bob Marley";

const built = await Bun.build({
	entrypoints: [join(import.meta.dir, "worker.ts")],
	target: "node",
	format: "esm",
});

if (!built.success || built.outputs[0] === undefined) {
	throw new AggregateError(built.logs, "Could not bundle the worker");
}

const miniflare = new Miniflare({
	modules: true,
	script: await built.outputs[0].text(),
	compatibilityDate: "2026-01-01",
	compatibilityFlags: ["nodejs_compat"],
	d1Databases: { DB: "bank" },
	bindings: { MASTER_KEY: randomBytes(32).toString("base64") },
});

const call = async (method: string, path: string, body?: unknown) => {
	const response = await miniflare.dispatchFetch(`http://bank.example${path}`, {
		method,
		...(body === undefined ? {} : { body: JSON.stringify(body) }),
	});

	return { status: response.status, body: (await response.json()) as any };
};

/**
 * Where these values are still held in the worker's D1, read from here, not
 * through a route of the worker: a scan reads every table it is pointed at,
 * which is for a test or an operator, never for a request.
 */
const find = async (
	values: ReadonlyArray<string>,
	tables?: ReadonlyArray<string>,
) => {
	const d1 = (await miniflare.getD1Database("DB")) as unknown as D1DatabaseLike;

	return Effect.runPromise(
		Effect.provideService(
			findSqliteAsyncValues(values, { tables }),
			SqliteAsyncDatabase,
			makeD1Database(d1),
		),
	);
};

const balancesOf = (rows: ReadonlyArray<{ owner: string; balance: number }>) =>
	rows.map((row) => `${row.owner}: ${row.balance}`).join(", ");

try {
	console.log("1. Commands over HTTP become events in D1");
	await call("POST", "/open", { id: "alice", owner: "Alice" });
	await call("POST", "/open", { id: "bob", owner: "Bob" });
	await call("POST", "/deposit", { id: "alice", amount: 100 });
	await call("POST", "/transfer", { from: "alice", to: "bob", amount: 30 });

	const owners = await call("GET", "/owners");

	console.log(
		`    owners, written in the batch with the events: ${owners.body.map((row: { owner: string }) => row.owner).join(", ")}`,
	);

	console.log(
		"2. What the domain refuses is a status code, and nothing is written",
	);

	const refused = await call("POST", "/withdraw", { id: "bob", amount: 500 });
	const twice = await call("POST", "/open", { id: "alice", owner: "Alice" });

	console.log(
		`    ${refused.status} ${refused.body.error}, ${twice.status} ${twice.body.error}`,
	);

	console.log("3. Writers of the same version cannot both win");

	const race = await Promise.all(
		Array.from({ length: 8 }, () =>
			call("POST", "/deposit", { id: "bob", amount: 1 }),
		),
	);

	const won = race.filter((response) => response.status === 201).length;
	const lost = race.filter((response) => response.status === 409).length;

	// How many lose depends on timing; that none is lost or doubled does not.
	console.log(
		`    eight deposits at once: ${won} written, ${lost} told to retry (409)`,
	);

	console.log("4. The read model catches up exactly once, whoever asks");

	const reads = await Promise.all(
		Array.from({ length: 5 }, () => call("GET", "/balances")),
	);

	const balances = reads[0]?.body ?? [];

	console.log(`    five requests at once: ${balancesOf(balances)}`);

	console.log("5. Two requests for one username: exactly one registers");

	const ana = await Promise.all([
		call("POST", "/register", { id: "u-1", username: "ana" }),
		call("POST", "/register", { id: "u-2", username: "ana" }),
	]);

	const anaOk = ana.filter((response) => response.status === 201).length;
	const anaOther = ana.find((response) => response.status !== 201);

	console.log(
		`    two concurrent registrations: ${anaOk} registered, the other answered ${anaOther?.status} ${anaOther?.body.error}`,
	);

	const again = await call("POST", "/register", { id: "u-3", username: "ana" });

	console.log(`    u-3 as ana: ${again.status} ${again.body.error}`);

	console.log("6. A cron trigger keeps it fresh, and it can be rebuilt");
	await call("POST", "/deposit", { id: "alice", amount: 5 });

	const worker = (await miniflare.getWorker()) as unknown as {
		readonly scheduled: (options: { cron: string }) => Promise<unknown>;
	};

	await worker.scheduled({ cron: "* * * * *" });

	const rebuilt = await call("POST", "/rebuild");
	const final = await call("GET", "/balances");

	console.log(
		`    rebuilt from ${rebuilt.body.replayed} events: ${balancesOf(final.body)}`,
	);

	console.log(
		"7. Declared customer fields are encrypted in D1, and one key destroys a customer",
	);
	const c1 = await call("POST", "/customers", { id: "a", name: ALICE });
	const c2 = await call("POST", "/customers", { id: "b", name: BOB });

	if (c1.status !== 201 || c2.status !== 201) {
		throw new Error(
			`Expected 201 for customers, got ${c1.status} ${JSON.stringify(c1.body)}, ${c2.status} ${JSON.stringify(c2.body)}`,
		);
	}

	const directoryBefore = await call("GET", "/directory");

	if (
		directoryBefore.status !== 200 ||
		directoryBefore.body.length !== 2 ||
		directoryBefore.body[0]?.name !== ALICE ||
		directoryBefore.body[1]?.name !== BOB
	) {
		throw new Error(
			`Expected both customers in directory before destroy, got ${directoryBefore.status} ${JSON.stringify(directoryBefore.body)}`,
		);
	}

	const stored = await call("GET", "/customers-stored");
	const storedEvents = stored.body.events as ReadonlyArray<{
		aggregate_id: string;
		payload: string;
	}>;

	const storedSnapshots = stored.body.snapshots as ReadonlyArray<{
		aggregate_id: string;
		payload: string;
	}>;

	// Both customers were written, and a snapshot of each: what the scan reads.
	if (storedEvents.length !== 2 || storedSnapshots.length !== 2) {
		throw new Error("Expected two customer events and two snapshots");
	}

	// Each holds its name as a sealed value, not as text.
	for (const row of [...storedEvents, ...storedSnapshots]) {
		const sealed = (JSON.parse(row.payload) as Record<string, unknown>)["name"];

		if (
			typeof sealed !== "string" ||
			typeof parseProtectedValue(sealed) === "string"
		) {
			throw new Error("Expected encrypted customer name at rest");
		}
	}

	// Neither name is in the events or the snapshots in the clear.
	const atRest = await find([ALICE, BOB], ["events", "customer_snapshots"]);

	if (atRest.length !== 0) {
		throw new Error(
			`Expected no customer name at rest, got ${JSON.stringify(atRest)}`,
		);
	}

	await call("POST", "/customers/a/forget");

	const alice = await call("GET", "/customers/a");
	const bob = await call("GET", "/customers/b");
	const directoryAfter = await call("POST", "/directory/rebuild");
	// In no table of the database, the rebuilt directory among them.
	const aliceLeft = await find([ALICE]);
	const bobLeft = await find([BOB]);

	console.log("    forgotten customer erased; other customer intact");

	if (
		alice.body.name !== "" ||
		bob.body.name !== BOB ||
		directoryAfter.body.length !== 1 ||
		directoryAfter.body[0]?.name !== BOB ||
		aliceLeft.length !== 0 ||
		bobLeft.length !== 1
	) {
		throw new Error("Unexpected erasure or directory outcome");
	}

	if (
		balancesOf(final.body) !== `Alice: 75, Bob: ${30 + won}` ||
		refused.status !== 422 ||
		won < 1 ||
		won + lost !== race.length ||
		reads.some((read) => balancesOf(read.body) !== balancesOf(balances)) ||
		anaOk !== 1 ||
		ana.some(
			(response) =>
				response.status !== 201 &&
				response.status !== 409 &&
				response.status !== 422,
		) ||
		again.status !== 422 ||
		again.body.error !== "UsernameTaken"
	) {
		throw new Error(`Unexpected outcome: ${balancesOf(final.body)}`);
	}

	// What the worker declares, asked of the worker and checked like the rest.
	expectDescribed((await call("GET", "/description")).body, {
		aggregates: ["Account", "Campus", "Customer"],
		personal: 2,
	});
} finally {
	await miniflare.dispose();
}
