import { afterAll, beforeAll, expect, test } from "bun:test";
import { execFileSync, spawnSync } from "node:child_process";
import {
	mkdirSync,
	mkdtempSync,
	readFileSync,
	realpathSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const root = mkdtempSync(join(tmpdir(), "framework-composition-"));

const git = (cwd: string, ...args: string[]) =>
	execFileSync("git", args, { cwd, stdio: "pipe" });

const pinnedDependency = (remote: string) =>
	`git+file://${remote}#framework@0.1.0`;

const install = (cwd: string) =>
	spawnSync("bun", ["install"], { cwd, encoding: "utf8" });

beforeAll(() => {
	const source = join(root, "framework-source");
	const remote = join(root, "framework.git");

	git(root, "clone", "--local", process.cwd(), source);
	writeFileSync(
		join(source, "src/core/index.ts"),
		`${readFileSync(join(source, "src/core/index.ts"), "utf8")}\nexport const marker = "git-pinned"\n`,
	);
	git(source, "add", ".");
	git(
		source,
		"-c",
		"user.email=test@example.com",
		"-c",
		"user.name=Test",
		"commit",
		"-qm",
		"framework@0.1.0",
	);
	git(source, "tag", "-f", "framework@0.1.0");
	git(root, "clone", "--bare", source, remote);
});

afterAll(() => rmSync(root, { recursive: true, force: true }));

const writeConsumer = (dir: string, remote: string) => {
	mkdirSync(dir, { recursive: true });
	writeFileSync(
		join(dir, "package.json"),
		JSON.stringify({
			name: "framework-composition-consumer",
			private: true,
			type: "module",
			dependencies: { "@lemol/framework": pinnedDependency(remote) },
			scripts: { "assert-marker": "bun assert-marker.ts" },
		}),
	);
	writeFileSync(
		join(dir, "assert-marker.ts"),
		[
			'import { marker } from "@lemol/framework/core"',
			'import { realpathSync } from "node:fs"',
			'import { dirname, join } from "node:path"',
			"",
			'const entrypoint = new URL(import.meta.resolve("@lemol/framework/core"))',
			'const packagePath = realpathSync(join(dirname(entrypoint.pathname), "../..", "package.json"))',
			"console.log(JSON.stringify({ marker, packagePath }))",
			"",
		].join("\n"),
	);
};

test("Bun resolves standalone Git and composed local framework sources", () => {
	const remote = join(root, "framework.git");
	const standalone = join(root, "standalone");
	const composed = join(root, "composed");
	const framework = join(composed, "repos/framework");
	const mionso = join(composed, "repos/mionso");

	writeConsumer(standalone, remote);
	expect(install(standalone).status).toBe(0);
	const standaloneRun = spawnSync("bun", ["run", "assert-marker"], {
		cwd: standalone,
		encoding: "utf8",
	});

	expect(standaloneRun.status).toBe(0);
	expect(JSON.parse(standaloneRun.stdout).marker).toBe("git-pinned");

	mkdirSync(composed, { recursive: true });
	git(composed, "clone", remote, framework);
	writeFileSync(
		join(framework, "src/core/index.ts"),
		`${readFileSync(join(framework, "src/core/index.ts"), "utf8").replace('export const marker = "git-pinned"', 'export const marker = "local-uncommitted"')}`,
	);
	writeConsumer(mionso, remote);
	writeFileSync(
		join(composed, "package.json"),
		JSON.stringify({
			private: true,
			workspaces: ["repos/framework", "repos/mionso"],
			overrides: { "@lemol/framework": "file:./repos/framework" },
		}),
	);

	expect(install(composed).status).toBe(0);
	const composedRun = spawnSync("bun", ["run", "assert-marker"], {
		cwd: mionso,
		encoding: "utf8",
	});

	expect(composedRun.status).toBe(0);
	expect(JSON.parse(composedRun.stdout)).toEqual({
		marker: "local-uncommitted",
		packagePath: realpathSync(join(framework, "package.json")),
	});
	expect(readFileSync(join(mionso, "package.json"), "utf8")).toContain(
		pinnedDependency(remote),
	);
});
