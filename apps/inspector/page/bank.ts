import { makeBankPlayground } from "../../../examples/bank/playground-sqlite.ts";
import { runInspector } from "./inspector.tsx";
import { begin, openInPage, play } from "./system.ts";

/**
 * The bank's playground and the inspector in one page: accounts, a read
 * model that lags, seals to break and verify, and customers whose names are
 * sealed under keys of their own, all in this page's memory. The fork is a
 * second store in the same page, shown once something was forked. Nothing
 * is sent anywhere, and loading the page again starts the bank afresh.
 */
begin("The bank", async () => {
	const playground = await makeBankPlayground(openInPage);

	// Two accounts, a deposit, a withdrawal the rules refuse, and a customer
	// whose name is sealed and whose address is kept apart.
	await play(playground.inspect, "/_inspect", [
		["dispatch", { _tag: "OpenAccount", id: "alice", owner: "Alice" }],
		["dispatch", { _tag: "OpenAccount", id: "bob", owner: "Bob" }],
		["dispatch", { _tag: "Deposit", id: "alice", amount: "100" }],
		["dispatch", { _tag: "Withdraw", id: "bob", amount: "500" }],
		["register", { id: "cus-1", name: "Ada Achterberg" }],
		["contact", { id: "cus-1", email: "ada@example.test" }],
	]);

	await runInspector({
		"/_inspect": playground.inspect,
		"/_fork": playground.fork,
	});
});
