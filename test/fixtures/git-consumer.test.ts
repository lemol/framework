import { afterAll, beforeAll, expect, test } from "bun:test";
import { execFileSync, spawnSync } from "node:child_process";
import {
	mkdirSync,
	mkdtempSync,
	readFileSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const root = mkdtempSync(join(tmpdir(), "framework-git-consumer-"));
const git = (cwd: string, ...args: string[]) =>
	execFileSync("git", args, { cwd, stdio: "pipe" });

beforeAll(() => {
	const tagged = join(root, "tagged");
	const remote = join(root, "remote.git");
	git(root, "clone", "--local", process.cwd(), tagged);
	git(tagged, "tag", "-f", "framework@0.1.0");
	git(root, "clone", "--bare", tagged, remote);
});

afterAll(() => rmSync(root, { recursive: true, force: true }));

test("installs and imports every public framework subpath from Git", () => {
	const consumer = join(root, "consumer");
	const remote = join(root, "remote.git");
	mkdirSync(consumer, { recursive: true });
	writeFileSync(
		join(consumer, "package.json"),
		JSON.stringify({
			name: "framework-git-consumer",
			private: true,
			type: "module",
			dependencies: {
				"@lemol/framework": `git+file://${remote}#framework@0.1.0`,
				effect: "4.0.0-rc.108",
			},
			scripts: { contract: "bun contract.ts" },
		}),
	);
	writeFileSync(
		join(consumer, "contract.ts"),
		`import "@lemol/framework/core"\nimport "@lemol/framework/monolith"\nimport "@lemol/framework/eventstore-sqlite"\nimport "@lemol/framework/eventstore-sqlite/bun-sqlite"\nconsole.log("ok")\n`,
	);
	const install = spawnSync("bun", ["install"], {
		cwd: consumer,
		encoding: "utf8",
	});
	expect(install.status).toBe(0);
	const run = spawnSync("bun", ["run", "contract"], {
		cwd: consumer,
		encoding: "utf8",
	});
	expect(run.status).toBe(0);
	expect(run.stdout).toContain("ok");
	expect(readFileSync(join(consumer, "package.json"), "utf8")).toContain(
		"framework@0.1.0",
	);
});
