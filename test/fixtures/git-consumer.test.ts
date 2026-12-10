import { afterAll, beforeAll, expect, test } from "bun:test";
import { execFileSync, spawnSync } from "node:child_process";
import {
	cpSync,
	existsSync,
	mkdirSync,
	mkdtempSync,
	readFileSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

const root = mkdtempSync(join(tmpdir(), "framework-git-consumer-"));

const subpaths = [
	"core",
	"eventstore-sqlite",
	"eventstore-sqlite/bun-sqlite",
	"eventstore-sqlite/node-sqlite",
	"eventstore-sqlite/rewrite",
	"eventstore-d1",
	"eventstore-do",
	"monolith-sqlite",
	"utils-sqlite",
	"eventstore-pg",
	"eventstore-pg/bun-sql",
	"eventstore-pg/effect-pg",
	"eventstore-pg/rewrite",
	"monolith-pg",
	"utils-pg",
	"distributed-pg",
];

const git = (cwd: string, ...args: string[]) =>
	execFileSync("git", args, { cwd, stdio: "pipe" });

beforeAll(() => {
	const source = process.cwd();
	const tagged = join(root, "tagged");
	const remote = join(root, "remote.git");

	git(root, "clone", "--local", source, tagged);

	// The release under test is the working tree, not the last commit: what is
	// about to be committed has to install too. Git lists another repository
	// inside this one, such as a worktree, as a directory: not part of it.
	const files = git(source, "ls-files", "-co", "--exclude-standard", "-z")
		.toString()
		.split("\0")
		.filter(
			(file) =>
				file !== "" && !file.endsWith("/") && existsSync(join(source, file)),
		);

	git(tagged, "rm", "-rq", "--ignore-unmatch", ".");

	for (const file of files) {
		mkdirSync(dirname(join(tagged, file)), { recursive: true });
		cpSync(join(source, file), join(tagged, file));
	}

	git(tagged, "add", "-A");
	git(
		tagged,
		"-c",
		"user.name=consumer",
		"-c",
		"user.email=consumer@example.invalid",
		"commit",
		"-q",
		"--allow-empty",
		"-m",
		"working tree",
	);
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
				"@effect/sql-pg": "4.0.0",
				effect: "4.0.0",
			},
			scripts: { contract: "bun contract.ts" },
		}),
	);
	writeFileSync(
		join(consumer, "contract.ts"),
		`${subpaths.map((subpath) => `import "@lemol/framework/${subpath}"`).join("\n")}\nconsole.log("ok")\n`,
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

	expect(run.stderr).not.toContain("error");
	expect(run.status).toBe(0);
	expect(run.stdout).toContain("ok");
	expect(readFileSync(join(consumer, "package.json"), "utf8")).toContain(
		"framework@0.1.0",
	);
});

test("the SQLite subpaths import without the Postgres driver installed", () => {
	const consumer = join(root, "sqlite-consumer");
	const remote = join(root, "remote.git");

	mkdirSync(consumer, { recursive: true });
	writeFileSync(
		join(consumer, "package.json"),
		JSON.stringify({
			name: "framework-sqlite-consumer",
			private: true,
			type: "module",
			dependencies: {
				"@lemol/framework": `git+file://${remote}#framework@0.1.0`,
				effect: "4.0.0",
			},
		}),
	);
	writeFileSync(
		join(consumer, "contract.ts"),
		`${subpaths
			.filter((subpath) => subpath !== "eventstore-pg/effect-pg")
			.map((subpath) => `import "@lemol/framework/${subpath}"`)
			.join("\n")}\nconsole.log("ok")\n`,
	);

	expect(
		spawnSync("bun", ["install"], { cwd: consumer, encoding: "utf8" }).status,
	).toBe(0);
	expect(existsSync(join(consumer, "node_modules/@effect/sql-pg"))).toBe(false);

	const run = spawnSync("bun", ["contract.ts"], {
		cwd: consumer,
		encoding: "utf8",
	});

	expect(run.status).toBe(0);
	expect(run.stdout).toContain("ok");
});
