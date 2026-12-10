/**
 * Runs the Durable Object worker beside this file on the Workers runtime,
 * locally through Miniflare, and talks to it over HTTP.
 *
 *   bun examples/do-worker/main.ts
 *
 * Shows: one Durable Object per branch of the bank, commands over HTTP in a
 * synchronous transaction, an inline read model whose handler reads before it
 * writes (tracking each account's peak balance), a failed transfer rolled back
 * whole, and rebuilding the read model from the log.
 */
import { join } from "node:path";
import { Miniflare } from "miniflare";
import { describeBank } from "../bank/inspect";
import { expectDescribed } from "../inspect";
import type { SummaryRow } from "./worker";

const built = await Bun.build({
	entrypoints: [join(import.meta.dir, "worker.ts")],
	target: "browser",
	format: "esm",
	external: ["cloudflare:workers"],
});

if (!built.success || built.outputs[0] === undefined) {
	throw new AggregateError(built.logs, "Could not bundle the worker");
}

const miniflare = new Miniflare({
	modules: true,
	script: await built.outputs[0].text(),
	compatibilityDate: "2026-01-01",
	durableObjects: {
		BANK: { className: "Bank", useSQLite: true },
	},
});

const call = async (
	branch: string,
	method: string,
	path: string,
	body?: unknown,
) => {
	const response = await miniflare.dispatchFetch(
		`http://bank.example/branches/${branch}${path}`,
		{
			method,
			...(body === undefined ? {} : { body: JSON.stringify(body) }),
		},
	);

	return { status: response.status, body: (await response.json()) as any };
};

const formatSummary = (rows: ReadonlyArray<SummaryRow>) =>
	rows
		.map(
			(row) =>
				`${row.owner}: ${row.balance} (peak ${row.peak_balance}, ${row.movements} moves)`,
		)
		.join(", ");

try {
	console.log("1. Commands over HTTP become events in a branch Durable Object");
	await call("north", "POST", "/open", { id: "alice", owner: "Alice" });
	await call("north", "POST", "/open", { id: "bob", owner: "Bob" });
	await call("north", "POST", "/deposit", { id: "alice", amount: 100 });
	await call("north", "POST", "/transfer", {
		from: "alice",
		to: "bob",
		amount: 30,
	});

	const north = await call("north", "GET", "/summary");

	console.log(
		`    north branch (inline, read-before-write): ${formatSummary(north.body)}`,
	);

	console.log(
		"2. A failed transfer rolls back both the events and the inline read model",
	);

	const overdraft = await call("north", "POST", "/withdraw", {
		id: "bob",
		amount: 500,
	});

	const nowhere = await call("north", "POST", "/transfer", {
		from: "alice",
		to: "carol",
		amount: 10,
	});

	const afterRefusals = await call("north", "GET", "/summary");

	console.log(
		`    refused: ${overdraft.status} ${overdraft.body.error}, ${nowhere.status} ${nowhere.body.error}`,
	);
	console.log(
		`    north branch unchanged: ${formatSummary(afterRefusals.body)}`,
	);

	console.log("3. Each branch is its own Durable Object with its own log");
	await call("south", "POST", "/open", { id: "carol", owner: "Carol" });
	await call("south", "POST", "/deposit", { id: "carol", amount: 250 });

	const south = await call("south", "GET", "/summary");

	console.log(`    south branch: ${formatSummary(south.body)}`);

	console.log("4. The read model can be rebuilt from the log");

	const rebuilt = await call("north", "POST", "/rebuild");
	const finalNorth = await call("north", "GET", "/summary");

	console.log(
		`    north rebuilt from ${rebuilt.body.replayed} events: ${formatSummary(finalNorth.body)}`,
	);

	// Exact bigint amounts beyond Number.MAX_SAFE_INTEGER and controlled errors
	// for malformed amounts or malformed branch routes.
	await call("vault", "POST", "/open", { id: "reserve", owner: "Reserve" });
	await call("vault", "POST", "/deposit", {
		id: "reserve",
		amount: "9007199254740993",
	});
	await call("vault", "POST", "/deposit", { id: "reserve", amount: 1 });

	const badAmount = await call("vault", "POST", "/deposit", {
		id: "reserve",
		amount: "1.5",
	});

	const vault = await call("vault", "GET", "/summary");

	const malformedRoute = await miniflare.dispatchFetch(
		"http://bank.example/branches/north//any/summary",
	);

	const expectedNorth =
		"Alice: 70 (peak 100, 2 moves), Bob: 30 (peak 30, 1 moves)";

	const expectedSouth = "Carol: 250 (peak 250, 1 moves)";
	const expectedVault =
		"Reserve: 9007199254740994 (peak 9007199254740994, 2 moves)";

	if (
		formatSummary(north.body) !== expectedNorth ||
		formatSummary(afterRefusals.body) !== expectedNorth ||
		formatSummary(finalNorth.body) !== expectedNorth ||
		formatSummary(south.body) !== expectedSouth ||
		formatSummary(vault.body) !== expectedVault ||
		overdraft.status !== 422 ||
		nowhere.status !== 422 ||
		badAmount.status !== 400 ||
		badAmount.body.error !== "InvalidAmount" ||
		malformedRoute.status !== 404 ||
		rebuilt.body.replayed !== 5
	) {
		throw new Error(
			`Unexpected outcome: north=${formatSummary(finalNorth.body)}, south=${formatSummary(south.body)}, vault=${formatSummary(vault.body)}, badAmount=${badAmount.status}, malformedRoute=${malformedRoute.status}`,
		);
	}
} finally {
	await miniflare.dispose();
}

// What it declares, described, and checked like the rest of its outcome.
expectDescribed(describeBank({ name: "bank-do" }), {
	aggregates: ["Account"],
	personal: 1,
});
