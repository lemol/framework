import { describe, expect, it } from "bun:test";
import {
	CONTRACT_VERSION,
	type Recording,
	decodeActionOutcome,
	decodeActions,
	defineAction,
	defineSimpleAction,
	describeActions,
	dispatchAction,
	inspectHandler,
} from "@lemol/framework/inspect";
import { Data, Effect, Schema } from "effect";
import { AccountCommand } from "../../examples/bank/domain";
import { describeBank } from "../../examples/bank/inspect";

class InsufficientFunds extends Data.TaggedError("InsufficientFunds")<{
	readonly message: string;
}> {}

const description = describeBank({ name: "bank" });

const recording: Recording = {
	version: CONTRACT_VERSION,
	system: "bank",
	recordedAt: "2026-01-01T00:00:00.000Z",
	values: "masked",
	entries: [],
};

const runtime = { runPromise: Effect.runPromise };

const fixture = () => {
	const dispatched: Array<unknown> = [];
	let swept = 0;

	const actions = {
		dispatch: dispatchAction({
			commands: AccountCommand,
			dispatch: (command) =>
				command._tag === "Withdraw"
					? Effect.fail(new InsufficientFunds({ message: "holds 30" }))
					: Effect.sync(() => {
							dispatched.push(command);
						}),
			tryCommand: (command) =>
				Effect.succeed({ wouldStore: [command._tag], amount: 5n }),
		}),
		sweep: defineSimpleAction({
			label: "Sweep retention",
			run: Effect.sync(() => {
				swept += 1;

				return { swept };
			}),
		}),
		due: defineSimpleAction({
			label: "Sweep, or say what is due",
			run: Effect.sync(() => {
				swept += 1;

				return { swept };
			}),
			dryRun: Effect.sync(() => ({ due: 2, swept })),
		}),
		forget: defineAction({
			label: "Forget a subject",
			input: Schema.Struct({ subject: Schema.String, reason: Schema.String }),
			run: (input) => Effect.succeed({ forgotten: input.subject }),
		}),
		broken: defineSimpleAction({
			label: "Breaks",
			run: Effect.die(new Error("password=hunter2")),
		}),
	};

	const handler = inspectHandler(
		{ description, recording: Effect.succeed(recording) },
		runtime,
		{ actions, allowOrigin: "http://viewer.test" },
	);

	const ask = async (
		name: string,
		body: unknown,
		headers: Record<string, string> = { "content-type": "application/json" },
	) =>
		handler(
			new Request(`http://inspect.test/actions/${name}`, {
				method: "POST",
				headers,
				body: typeof body === "string" ? body : JSON.stringify(body),
			}),
		);

	return { handler, ask, dispatched, swept: () => swept };
};

describe("an inspector's actions", () => {
	it("are described by name, with a form for each command and each field", () => {
		const described = describeActions({
			dispatch: dispatchAction({
				commands: AccountCommand,
				dispatch: () => Effect.void,
			}),
			forget: defineAction({
				label: "Forget a subject",
				changes: true,
				input: Schema.Struct({ subject: Schema.String }),
				run: () => Effect.void,
			}),
			verify: defineSimpleAction({
				label: "Verify the log",
				changes: false,
				run: Effect.void,
			}),
		});

		expect(
			described.map((each) => [each.name, each.changes, each.dryRun]),
		).toEqual([
			["dispatch", true, false],
			["forget", true, false],
			["verify", false, false],
		]);

		expect(described[0]?.forms.map((form) => form.type)).toEqual([
			"OpenAccount",
			"Deposit",
			"Withdraw",
			"Transfer",
			"CloseAccount",
		]);

		expect(described[0]?.forms[1]?.fields).toEqual([
			{ path: "id", type: "string", optional: false },
			{ path: "amount", type: "bigint", optional: false },
		]);
		expect(described[1]?.forms).toEqual([
			{ fields: [{ path: "subject", type: "string", optional: false }] },
		]);
		expect(described[2]?.forms).toEqual([{ fields: [] }]);
	});

	it("are listed over HTTP only when the application passed some", async () => {
		const { handler } = fixture();

		const listed = decodeActions(
			await (await handler(new Request("http://inspect.test/actions"))).json(),
		);

		expect(listed.actions.map((each) => each.name)).toEqual([
			"dispatch",
			"sweep",
			"due",
			"forget",
			"broken",
		]);
		expect(listed.actions[0]?.dryRun).toBe(true);

		const plain = inspectHandler(
			{ description, recording: Effect.succeed(recording) },
			runtime,
		);

		expect(
			(await plain(new Request("http://inspect.test/actions"))).status,
		).toBe(404);
		expect(
			(
				await plain(
					new Request("http://inspect.test/actions/dispatch", {
						method: "POST",
						headers: { "content-type": "application/json" },
						body: "{}",
					}),
				)
			).status,
		).toBe(405);
	});

	it("decode their input from JSON, run, and answer with the result", async () => {
		const { ask, dispatched, swept } = fixture();

		const done = decodeActionOutcome(
			await (
				await ask("dispatch", {
					input: { _tag: "Deposit", id: "alice", amount: "100" },
				})
			).json(),
		);

		expect(done).toEqual({
			status: "done",
			dryRun: false,
			result: { accepted: true },
		});
		expect(dispatched).toEqual([
			{ _tag: "Deposit", id: "alice", amount: 100n },
		]);

		expect(await (await ask("sweep", {})).json()).toEqual({
			status: "done",
			dryRun: false,
			result: { swept: 1 },
		});
		expect(swept()).toBe(1);

		expect(
			await (
				await ask("forget", { input: { subject: "cus-1", reason: "asked" } })
			).json(),
		).toEqual({
			status: "done",
			dryRun: false,
			result: { forgotten: "cus-1" },
		});
	});

	it("tell a refusal by its tag, as an answer", async () => {
		const { ask, dispatched } = fixture();

		const response = await ask("dispatch", {
			input: { _tag: "Withdraw", id: "bob", amount: "500" },
		});

		expect(response.status).toBe(200);
		expect(decodeActionOutcome(await response.json())).toEqual({
			status: "refused",
			dryRun: false,
			error: "InsufficientFunds",
			message: "holds 30",
		});
		expect(dispatched).toEqual([]);
	});

	it("can be asked what they would do, storing nothing", async () => {
		const { ask, dispatched } = fixture();

		expect(
			await (
				await ask("dispatch", {
					input: { _tag: "Deposit", id: "alice", amount: "5" },
					dryRun: true,
				})
			).json(),
		).toEqual({
			status: "done",
			dryRun: true,
			result: { wouldStore: ["Deposit"], amount: "5" },
		});
		expect(dispatched).toEqual([]);

		expect(await (await ask("sweep", { dryRun: true })).json()).toMatchObject({
			status: "invalid",
		});

		// An action that takes nothing can be tried too, when it says how.
		expect(await (await ask("due", { dryRun: true })).json()).toEqual({
			status: "done",
			dryRun: true,
			result: { due: 2, swept: 0 },
		});
	});

	it("say an input is invalid without running anything", async () => {
		const { ask, dispatched } = fixture();

		const outcome = decodeActionOutcome(
			await (
				await ask("dispatch", {
					input: { _tag: "Deposit", id: "alice", amount: "a lot" },
				})
			).json(),
		);

		expect(outcome.status).toBe("invalid");
		expect(dispatched).toEqual([]);
		expect((await ask("dispatch", "not json")).status).toBe(400);
	});

	it("answer only JSON, from this origin or the one allowed, by a name they hold", async () => {
		const { ask, swept } = fixture();

		expect(
			(
				await ask("sweep", "x=1", {
					"content-type": "application/x-www-form-urlencoded",
				})
			).status,
		).toBe(415);

		expect(
			(
				await ask(
					"sweep",
					{},
					{ "content-type": "application/json", origin: "http://evil.test" },
				)
			).status,
		).toBe(403);

		expect(
			(
				await ask(
					"sweep",
					{},
					{ "content-type": "application/json", origin: "http://viewer.test" },
				)
			).status,
		).toBe(200);

		expect((await ask("constructor", {})).status).toBe(404);
		expect((await ask("nope", {})).status).toBe(404);
		expect(swept()).toBe(1);
	});

	it("tell nothing of a defect", async () => {
		const { ask } = fixture();
		const response = await ask("broken", {});

		expect(response.status).toBe(500);
		expect(await response.text()).not.toContain("hunter2");
	});
});
