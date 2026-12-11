/**
 * A playground: a system in memory that an inspector may act on.
 *
 *   bun examples/sqlite-playground/main.ts
 *   INSPECT_SERVE=4701 bun examples/sqlite-playground/main.ts
 *
 * Shows: `inspectHandler` given actions — dispatch a command or ask what it
 * would decide, step a read model that lags, archive and tombstone a stream,
 * seal the log, change an event behind it and have the verifier find it,
 * export what was done to one account as a given/when/then spec, and, over
 * customers whose names are sealed, restrict, hold, correct and forget, or
 * send the clock ahead until the retention sweep finds them due. A read
 * model can be stepped one event at a time, and the whole store forked: a
 * second one beside it, to take another path from a position. Each action
 * is an effect `bank/playground-sqlite.ts` wrote over the application's own
 * bus, repository, sealer and verifier: the handler adds no way in of its
 * own. This file opens the stores, serves the two handlers and asks them.
 *
 * Actions are for a store like this one, in memory and thrown away. With
 * `INSPECT_SERVE` set to a port it stays up, for a viewer to act on:
 *
 *   INSPECT_LIVE=http://localhost:4701/_inspect,http://localhost:4701/_fork bun --cwd apps/inspector dev
 */
import { layerSqlite as layerBunSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { layerSqlite as layerNodeSqlite } from "@lemol/framework/eventstore-sqlite/node-sqlite";
import {
	type ActionOutcome,
	type Recording,
	decodeActionOutcome,
	decodeActions,
	recordedEvents,
} from "@lemol/framework/inspect";
import { specify } from "@lemol/framework/testing";
import { Effect } from "effect";
import { accountRepositoryConfig, decideAccount, say } from "../bank/domain";
import { makeBankPlayground } from "../bank/playground-sqlite";

const layerSqlite =
	process.env.SQLITE_DRIVER === "node" ? layerNodeSqlite : layerBunSqlite;

const playground = await makeBankPlayground((schemaStatements) =>
	layerSqlite({ dbPath: ":memory:", schemaStatements }),
);

const tell = (line: string) => Effect.runPromise(say(line));

const port = Number(process.env.INSPECT_SERVE) || 0;

const server = Bun.serve({
	port,
	// Whoever reaches this may ask for every action: it listens on this
	// machine only.
	hostname: "127.0.0.1",
	fetch: (request) => {
		const route = new URL(request.url).pathname;

		if (route.startsWith("/_inspect/")) return playground.inspect(request);

		// Where the fork answers, once there is one.
		if (route.startsWith("/_fork/")) return playground.fork(request);

		return new Response("the application's own routes", { status: 404 });
	},
});

const at = (path: string, base = "/_inspect") =>
	`http://127.0.0.1:${server.port}${base}${path}`;

const ask = async (
	name: string,
	body: object = {},
	base = "/_inspect",
): Promise<ActionOutcome> =>
	decodeActionOutcome(
		await (
			await fetch(at(`/actions/${name}`, base), {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify(body),
			})
		).json(),
	);

const resultOf = (outcome: ActionOutcome) =>
	outcome.status === "done" ? (outcome.result as Record<string, unknown>) : {};

const recordingNow = async (base = "/_inspect") =>
	(await (await fetch(at("/recording", base))).json()) as Recording;

await tell(`1. What may be done here, asked of ${at("/actions")}`);

const offered = decodeActions(await (await fetch(at("/actions"))).json());

await tell(`    ${offered.actions.map((each) => each.name).join(", ")}`);

await tell("2. Commands, through the application's own bus");

const open = (id: string, owner: string) =>
	ask("dispatch", { input: { _tag: "OpenAccount", id, owner } });

await open("alice", "Alice");
await open("bob", "Bob");
await ask("dispatch", {
	input: { _tag: "Deposit", id: "alice", amount: "100" },
});

const refused = await ask("dispatch", {
	input: { _tag: "Withdraw", id: "bob", amount: "500" },
});

await tell(
	`    a withdrawal bob cannot cover: ${refused.status === "refused" ? refused.error : refused.status}`,
);

await tell("3. What a command would decide, storing nothing");

const tried = await ask("dispatch", {
	input: { _tag: "Withdraw", id: "alice", amount: "30" },
	dryRun: true,
});

const eventsBefore = recordedEvents(await recordingNow()).length;

await tell(
	`    would store ${JSON.stringify(resultOf(tried).wouldStore)}; the log still holds ${eventsBefore} events`,
);

await tell("4. A read model that lags, caught up when asked");

const behind = (await recordingNow()).entries.find(
	(entry) => entry.kind === "consumer" && entry.name === "account_turnover",
);

const caught = await ask("catch-up");

const caughtUp = (await recordingNow()).entries.find(
	(entry) => entry.kind === "consumer" && entry.name === "account_turnover",
);

await tell(
	`    account_turnover handled ${String(resultOf(caught).handled)}: at ${behind?.kind === "consumer" ? behind.position : "no checkpoint"}, then at ${caughtUp?.kind === "consumer" ? caughtUp.position : "?"}`,
);

await tell("5. Sealed, changed behind the log, and found");

const sealed = await ask("seal");
const soundFirst = await ask("verify");

await ask("tamper", { input: { position: 3, amount: 100000 } });

const broken = await ask("verify");

await tell(
	`    ${String(resultOf(sealed).seals)} seal; verified ${String(resultOf(soundFirst).status)}, then ${String(resultOf(broken).status)}: ${String(resultOf(broken).kind)}`,
);

await tell("6. The path taken, as a spec that holds");

const exported = await ask("spec", { input: { id: "bob" } });
const spec = String(resultOf(exported).spec);

await tell(
	spec
		.split("\n")
		.map((line) => `    ${line}`)
		.join("\n"),
);

await tell("7. A customer held, then forgotten: sealed, refused, erased");

await ask("register", { input: { id: "cus-1", name: "Ada Achterberg" } });

const person = { subject: "cus-1", reason: "playing" };

await ask("hold", { input: person });

const whileHeld = await ask("forget", { input: person });
const wouldForget = await ask("forget", { input: person, dryRun: true });

await ask("release", { input: person });

const forgot = await ask("forget", { input: person });
const gone = await ask("forgotten", { input: { subject: "cus-1" } });

await tell(
	`    held: ${whileHeld.status === "refused" ? whileHeld.error : whileHeld.status}; tried: stands ${String(resultOf(wouldForget).stands)}; released and forgotten: ${forgot.status}, ${String(resultOf(gone).stands)}, ${String(resultOf(gone).remaining)} left`,
);

await tell("8. Five years pass: nothing due, then due, then swept");

await ask("register", { input: { id: "cus-2", name: "Grace Brewster" } });

const dueNow = await ask("sweep", { dryRun: true });

await ask("advance", { input: { days: 2000 } });

const dueLater = await ask("sweep", { dryRun: true });
const swept = await ask("sweep", {});
const sweptAway = await ask("forgotten", { input: { subject: "cus-2" } });

const listed = (asked: ActionOutcome) =>
	asked.status === "done" && Array.isArray(asked.result)
		? asked.result
				.map((action) => `${String(action.then)} ${String(action.subject)}`)
				.join(",")
		: asked.status;

await tell(
	`    due today: [${listed(dueNow)}]; 2000 days on: [${listed(dueLater)}]; swept: [${listed(swept)}], cus-2 ${String(resultOf(sweptAway).stands)}`,
);

await tell("9. A read model stepped one event at a time");

const turnoverAt = async () => {
	const entry = (await recordingNow()).entries.find(
		(each) => each.kind === "consumer" && each.name === "account_turnover",
	);

	return entry?.kind === "consumer" ? entry.position : -1;
};

const stoodAt = await turnoverAt();

await ask("dispatch", { input: { _tag: "Deposit", id: "bob", amount: "7" } });
await ask("dispatch", { input: { _tag: "Deposit", id: "bob", amount: "8" } });

const stepOne = await ask("step");
const stepTwo = await ask("step");

await tell(
	`    one step: ${String(resultOf(stepOne).stepped)} entry; another: ${String(resultOf(stepTwo).stepped)}; from ${stoodAt} to ${String(resultOf(stepTwo).position)}`,
);

await tell("10. An address corrected, and what is held about its subject");

await ask("register", { input: { id: "cus-3", name: "Mary Shelley" } });
await ask("contact", { input: { id: "cus-3", email: "mary@exampel.test" } });

const corrected = await ask("correct", {
	input: { subject: "cus-3", email: "mary@example.test", reason: "misspelt" },
});

const heldAbout = await ask("held", { input: { subject: "cus-3" } });

await tell(
	`    corrected: ${corrected.status === "refused" ? `${corrected.error} ${corrected.message ?? ""}` : corrected.status}; held: ${JSON.stringify(resultOf(heldAbout).events)}`,
);

await tell("11. Forked at a position, and another path taken from there");

const mainBefore = recordedEvents(await recordingNow()).length;
const forked = await ask("fork", { input: { position: 3 } });
const forkStart = recordedEvents(await recordingNow("/_fork")).length;

// In the fork alice has only her deposit: here she withdraws.
const elsewhere = await ask(
	"dispatch",
	{ input: { _tag: "Withdraw", id: "alice", amount: "30" } },
	"/_fork",
);

const forkAfter = recordedEvents(await recordingNow("/_fork")).length;
const mainAfter = recordedEvents(await recordingNow()).length;
const whole = await ask("fork", { input: {} });

const wholeGone = await ask(
	"forgotten",
	{ input: { subject: "cus-1" } },
	"/_fork",
);

const forkOffers = decodeActions(
	await (await fetch(at("/actions", "/_fork"))).json(),
).actions.map((each) => each.name);

await tell(
	`    cut at 3: ${forkStart} events, then ${forkAfter} after a withdrawal (${elsewhere.status}); the playground still holds ${mainAfter}. Whole: ${String(resultOf(whole).events)} events, cus-1 ${String(resultOf(wholeGone).stands)}`,
);

// The text is code: run against the rules it was taken from, it passes.
const account = specify(
	{ ...accountRepositoryConfig, decide: decideAccount },
	"bob",
);

let holds = true;

try {
	new Function("account", spec)(account);
} catch {
	holds = false;
}

const last = await recordingNow();

const outcome = {
	offered: offered.actions.length,
	refused: refused.status === "refused" ? refused.error : refused.status,
	wouldStore: JSON.stringify(resultOf(tried).wouldStore),
	eventsBefore,
	handled: resultOf(caught).handled,
	seals: resultOf(sealed).seals,
	sound: resultOf(soundFirst).status,
	broken: `${String(resultOf(broken).status)}:${String(resultOf(broken).kind)}`,
	steps: resultOf(exported).steps,
	holds,
	told: last.entries
		.flatMap((entry) =>
			entry.kind === "integrity"
				? [entry.op === "seal" ? "seal" : (entry.result ?? "")]
				: [],
		)
		.join(),
	masked:
		!JSON.stringify(last).includes('"Alice"') &&
		!JSON.stringify(last).includes("Ada Achterberg") &&
		!JSON.stringify(last).includes("Grace Brewster") &&
		!JSON.stringify([last, heldAbout]).includes("Mary Shell") &&
		!JSON.stringify([last, heldAbout]).includes("mary@"),
	stepped: `${String(resultOf(stepOne).stepped)},${String(resultOf(stepTwo).stepped)}`,
	corrected: corrected.status,
	heldFields: JSON.stringify(
		(resultOf(heldAbout).events as Array<{ fields: unknown }> | undefined)?.map(
			(event) => event.fields,
		),
	),
	fork: `${String(resultOf(forked).cutAt)}:${forkStart}:${forkAfter}:${elsewhere.status}:${mainAfter - mainBefore}`,
	whole: `${String(resultOf(whole).events === mainAfter)}:${String(resultOf(wholeGone).stands)}`,
	forkForks: forkOffers.includes("fork"),
	due: `${listed(dueNow)}|${listed(dueLater)}|${listed(swept)}|${String(resultOf(sweptAway).stands)}`,
	held: whileHeld.status === "refused" ? whileHeld.error : whileHeld.status,
	wouldForget: resultOf(wouldForget).stands,
	forgot: `${forgot.status}:${String(resultOf(gone).stands)}:${String(resultOf(gone).remaining)}`,
	erased: recordedEvents(last).some((event) =>
		JSON.stringify(event.payload).includes('"state":"erased"'),
	),
};

if (
	outcome.offered !== 22 ||
	outcome.stepped !== "1,1" ||
	outcome.corrected !== "done" ||
	outcome.heldFields !== '[["name"],["email"]]' ||
	outcome.fork !== "3:3:4:done:0" ||
	outcome.whole !== "true:forgotten" ||
	outcome.forkForks ||
	outcome.due !== "|forget-subject cus-2|forget-subject cus-2|forgotten" ||
	outcome.held !== "OnHold" ||
	outcome.wouldForget !== "active" ||
	outcome.forgot !== "done:forgotten:0" ||
	!outcome.erased ||
	outcome.refused !== "InsufficientFunds" ||
	outcome.wouldStore !== '[{"_tag":"Withdrawn","id":"alice","amount":"30"}]' ||
	outcome.eventsBefore !== 3 ||
	outcome.handled !== 3 ||
	outcome.seals !== 1 ||
	outcome.sound !== "sound" ||
	outcome.broken !== "broken:altered" ||
	outcome.steps !== 2 ||
	!outcome.holds ||
	outcome.told !== "seal,sound,altered" ||
	!outcome.masked
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(outcome)}`);
}

await tell("played with: every action through the application's own services");

if (port === 0) {
	await server.stop(true);
	await playground.dispose();
} else {
	await tell(`acting on: ${at("/actions")} (Ctrl-C stops it)`);
}
