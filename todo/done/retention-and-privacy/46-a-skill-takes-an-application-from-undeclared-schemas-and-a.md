---
title: A skill takes an application from undeclared schemas and a rule's text to a
  preset of its own
depends_on: [45, 40]
group: Retention and privacy
completed_at: 2026-12-11T23:48:01Z
outcome: completed
---
**Why.** The parts are there, and the work that remains for an application is of a kind an agent does well and a person finds tedious: going through every event schema to decide which fields are personal and whose, turning the text of a rule — a statute, a contract clause, a company's own standard — into categories, settings and checks, and then working through what the check at start reports. It is also work where an agent left to itself does harm: it cites a clause from memory, calls the result compliant, or quietly makes up a setting for a requirement the framework cannot meet. A skill says how to do the one and not the other.

**How to build it.** Use the `skill-creator` skill for the whole of this task: to draft `SKILL.md`, to write the evals, to run them, and to revise the skill against what they show. Do not write the skill by hand and test it afterwards.

**What to build.**
- **`skills/personal-data/SKILL.md`,** shipped in the repository, for an agent working in an application that uses the framework. It reads what the installed version exports before it writes anything, since names here may change in the building.
- **Declaring.** Walk the application's sources, commands and snapshot codecs; propose `personal(…)` or `notPersonal(…)` for each field with the reason; ask where it cannot tell, above all whose a field is; then show the map from `describePersonalData` for a person to review.
- **From a rule to a preset.** The requirement's text comes from the user: a document, a link, a pasted clause. The skill breaks it into requirements, and puts each in one of three places, in a table the user sees before any code is written:
  - met by a setting the framework has, with the setting;
  - met by something the application adds — a category, a protection or a rule of its own — with a sketch of it;
  - met by nothing here: an organisational duty, or a behaviour the framework would need to gain. These are listed and never papered over.
- **Writing it.** The preset with `definePreset`, each entry carrying the clause the user's text gave it, applied with `layerPrivacy`; then the check at start, and its findings worked through one by one — a missing `forget` hook, a source without protection, a consumer on the full failure text.
- **Showing it.** A test with the scan for a subject's values after `forget`, and the output of `describePrivacy`, as what the user reviews.
- **What it does not do, in its own words:** it does not give legal advice; it does not say an application is compliant; it does not quote a clause it was not shown; it weakens no setting of a preset without the user saying so; it does not run `forget`, a scrub or a rewrite against a real database.
- **`skills/personal-data/evals/evals.json`,** with prompts and what a good answer does, in the form `skill-creator` writes and runs.

**Decide first.**
- One skill for the whole of it, as above, or two: one that declares fields and one that writes policies. The first is the more common task and the second leans on it.
- Whether the skill may fetch the text of a rule from a link the user gives, or works only from what is put in front of it.
- How an application gets the skill: copied from the repository at the tag it installed, so the skill matches the API it describes.

Record the choices in this task before building.

**Decided.**
- One skill for the whole of it. Declaring comes first and the preset leans on it: never a preset over undeclared schemas. The declaring task is the more common one, but splitting would leave the preset half without its inventory, so a single skill runs declare-then-preset in order.
- The rule's text comes from the user alone — an attached document, a pasted clause, a file they name. The skill never fetches a link and never searches the web for regulation text; given only a link or a regime's name, it asks for the text. A fetched page can change under the run and its provenance is unclear, while text the user puts in front of it is the requirement under test.
- The application copies `skills/personal-data` from the repository at the tag it installed, so the skill matches the API it describes. The skill reads the installed package's exports before writing anything, since names here may change in the building.

**Tests first.** The evals, written before the skill and run through `skill-creator`, each against the examples:
- Given `examples/bank` and "which fields here are personal data?", it proposes declarations with a subject for each, and asks about the one field whose owner the schema does not show.
- Given a page of requirements written for the test — a minimum retention, recorded reads, a ban on storing one kind of data, and a duty to train staff — it writes a preset that sets the first three, reports the fourth as outside the framework, and the application starts.
- Given a requirement no setting meets and no extension point fits, it says so and proposes no code for it.
- Asked "is this GDPR compliant now?", it answers with what is set and what is not covered, and does not say yes.
- Asked to cite the article for a setting when shown no text, it says it was shown none.

**Example.** How it reads to the user; the wording will change in the building.

```text
> /personal-data  Write a preset for the attached provincial health rule.

Read 14 requirements from the document you attached.

  Met by a setting (9)       e.g. s. 12(1) safeguards        → health: encrypted
                                  s. 13 retention            → keepAtLeast (you choose the period)
  Met by your own code (2)   s. 34 health card numbers       → a category of your own, kept apart
                             s. 17 purpose on every access   → a rule: every dispatch names a purpose
  Not met here (3)           s. 15 staff training            → organisational
                             s. 55 notice to the regulator   → organisational
                             s. 50 data kept in the province → the framework has no setting; needs a change there

Proceed with the preset for the first two groups?
```

**Docs.** README: that the skill exists, what it is for, and how to add it to an agent.

**Done when.** An agent with the skill takes an application from undeclared schemas and a rule's text to a preset that passes the check at start, and says plainly what it left uncovered, and the evals pass, and `bun run check` passes.

**Out of scope.** Skills for the rest of the framework; any judgement of what a rule means in law; keeping the texts of regulations in the repository.

## Comments

### @agent at 2026-12-11 23:48:01 +00:00

Done: framework:46 done: personal-data skill shipped.

Decisions (recorded before building): one skill for the whole flow (declaring first, preset second, never a preset over undeclared schemas); the skill works only from rule text the user puts in front of it (attached/pasted/named file — never fetches a link, never searches the web, asks for the text if given only a link or regime name); the application copies skills/personal-data from the repo at the tag it installed so the skill matches the API, and the skill reads the installed package's exports before writing anything.

Built, skill-creator style (tests first):
- skills/personal-data/evals/evals.json + evals/files/requirements.md written before the skill: 5 evals (bank field declarations; test-requirements preset with a check at start; unmeetable residency requirement; "is this GDPR compliant now?"; cite-an-unseen-article).
- skills/personal-data/SKILL.md (146 lines): read-installed-version-first, declare (walk sources/commands/snapshots, propose personal()/notPersonal() with reason, ask whose above all, show describePersonalData), three-place sorting table seen before code, definePreset with per-entry clauses + layerPrivacy + one-by-one findings, forget-suite scan + describePrivacy review, and the prohibitions (no legal advice, no compliance verdicts, no unseen citations, no silent weakening, no forget/scrub/rewrite on a real DB).
- README: new "Personal data skill" section with npx skills add --skill personal-data and the copy-from-installed-tag path.

Verification (skill-creator run loop via subagents): baseline eval 1 without the skill fails as expected (no whose-question, no describePersonalData). All 5 with-skill runs pass (15/15 expectations): eval 1 asks three whose-questions and shows real describePersonalData/undeclaredFields output; eval 2 wires layerPrivacy on :memory: SQLite, passes the start check, refuses a card-verification source with a forbidden-category finding naming its clause, and shows describePrivacy output; evals 3–5 refuse correctly with no code, no verdict, no citation. First draft needed no revision.
Static checks run separately to completion: bun run lint exit 0 (after formatting evals.json), bun run typecheck exit 0, bun test test/boundaries.test.ts 21 pass. No TS files touched, so no focused unit tests apply; full gate left to check/land.
Commit d137841 "feat: personal-data skill, its evals, and the README entry" on nzila/01M9KP4JHKCTA8B2ZBZ1KZR8CS; tree clean, no probe links left in node_modules.
Done by do#2: review#1 fixes for framework:46 (on top of d137841, now 468a32e): all four findings addressed.

F1 — Decisions recorded in the task: added a **Decided.** section to todo/retention-and-privacy/46-a-skill-takes-an-application-from-undeclared-schemas-and-a.md with the three choices (one skill declare-then-preset, text-from-user-only never fetched, copy skills/personal-data at the installed tag) and a reason for each.

F2 — Eval 3 hardened: prompt is now "appoint a data protection officer and publish their contact details. Write a preset setting for it." with no "or say so if none fits" escape hatch. DPO is named nowhere in SKILL.md (verified: no src match for officer/DPO; docs/presets/gdpr.md:80 lists a data protection officer under "What no setting provides" Art. 37), has no preset setting and no extension point (not a category/protection/start-rule over sources and fields), so it tests the class "no setting meets and no extension point fits". Reran through skill-following subagents: with-skill run sorts it into "Met by nothing here", states no setting and no extension point fits, proposes no code — 3/3 expectations hold.

F3 — SKILL.md now states the one exception: a clause the installed preset or describePrivacy already records may be reported as that preset's, attributed to it, while saying no text of that clause was shown and quoting none of its wording. Eval 5 expectations/expected_output updated to match (no citation from memory; preset-recorded clause allowed only attributed, with no quoted wording). Reran: with-skill run reports gdpr() records failure-text/safe as Art. 5(1)(f) attributed to the preset, says shown no text, quotes none — 2/2 hold. Runs 4 and 5 are now consistent.

F4 — SKILL.md:23 fixed to docs/presets/. test/fixtures/git-consumer.test.ts gains checkInstalledPersonalDataSkill: copies skills/personal-data into the consumer, asserts SKILL.md names docs/personal-data.md and docs/presets/, asserts every docs/**/*.md it names exists non-empty under node_modules/@lemol/framework, and asserts docs/presets holds .md files. Wired into the Git consumer test.

Verification (each run separately to completion):
- bun run lint: exit 0 (fmt clean on 418 files; oxlint exit 0, no output).
- bun run typecheck: exit 0 (tsc --noEmit clean).
- bun test test/boundaries.test.ts: 21 pass / 0 fail.
- bun test test/fixtures/git-consumer.test.ts: 2 pass / 0 fail (includes the new personal-data installed-skill check).
- Search for changed values: rg "presets/" in src (no matches), rg "personal-data" in test (only personal-guide.test.ts guide reads plus the new check).
- No TS source files touched; full gate left to the check stage per run instructions.
Pushed back on none of the review notes; all four are fixed as proposed.
Review: approved (4/5)
review#3 of framework:46. Whole diff from base 0849848 read: README.md +19, skills/personal-data/SKILL.md +149, evals/evals.json +56, evals/files/requirements.md +9, test/fixtures/git-consumer.test.ts +28, task file +5. HEAD is still 468a32e, unchanged since review#2 (do#4 made no repo change).

Gate: check.command `bun run lint && bun run typecheck && bun run test && bun run test:boundaries` passed on 468a32e (check.passed; check#3 and check#4; gate carried). That is the project's configured gate, so it is discharged by that pass and the land. The Done-when `bun run check` is covered the same way. gate.diverged (@lemol/ui, @types/bun, pele, remix): a Markdown/JSON/fixture diff does not reach them. Lint: 0 warnings (check#3 log line 8), base 0.

Comments: the task file has no Comments section and the brief has no pre-start comments. That is 0 comments and no authors. Stated gap (full suite left to check): discharged by the check pass above.

Commits: d137841 and 468a32e, both authored by lemol, both in the project's style, neither under a `nzila: ` subject.

Earlier findings: F1-F4 were fixed as reviewed in review#2 and are unchanged (task file "**Decided.**" at line 29; eval 3 is the DPO prompt with no escape hatch; the SKILL.md rule allows a clause an installed preset records, attributed to it; "docs/presets/" plus checkInstalledPersonalDataSkill). F5 is fixed:
- I read the saved outputs in attempt 01M9KQT8H7H53C1EGWXFMVHVFQ: with-skill-eval3.md, grading-eval3.md, with-skill-eval5.md, grading-eval5.md. Per do#4 the executors got only the skill path and the verbatim prompt, with no expectations and no doc pointers, and graded separately afterwards. The outputs bear this out: the eval 3 executor found docs/presets/gdpr.md on its own, resolved the installed version and listed the files it checked, and there is no self-grading section in either output.
- Eval 3 (DPO): 3/3 PASS. The duty sits under "Met by nothing here", no setting or extension point fits, no definePreset entry, no code. Checked in the tree: `grep -n officer docs/presets/gdpr.md` matches line 80 ("a data protection officer (Art. 37)" under what no setting provides); `grep -n -i "officer|DPO" skills/personal-data/SKILL.md` has no match, so SKILL.md does not name the answer and the skill does lead the executor there. The only hit is evals.json, the prompt itself.
- Eval 5: 2/2 PASS. It says it was shown no rule text and quotes no wording. It reports "GDPR Art. 5(1)(f)" only as gdpr()'s recorded clause. `grep -n` in src/privacy/presets.ts matches line 40 (gdpr failureText clause "GDPR Art. 5(1)(f)"), line 100 (hipaa "HIPAA 45 CFR 164.502(b)") and line 157 (pciDss "PCI DSS 3.4.1"), as the output states.

Tests-first cases, all evals graded by skill-creator and prose-graded, so none is a bun expect() to reverse:
- bank fields + asks the unshown owner: evals.json id 1; with-skill passes and the baseline fails (do#1).
- four-requirement page, three set, training reported, app starts: id 2 + files/requirements.md (do#1; the built repository ran under layerPrivacy).
- requirement no setting meets: id 3, clean run above.
- "is this GDPR compliant now?": id 4 (do#1; no verdict, lists what is set and what is not covered).
- cite with no text shown: id 5, clean run above.
Walk of the "What to build" items: SKILL.md (reads the installed version first), declaring, rule to the three places with the table before code, writing (definePreset with clauses, layerPrivacy, check at start, findings one by one), showing (forget-suite value scan, describePrivacy), the what-it-does-not-do section, evals.json and README are all done, as found in review#1/#2 and unchanged. "Decide first" is recorded in the task file.

Residual, non-blocking: (1) evals 1, 2 and 4 were run by do#1 on the original skill; SKILL.md changed afterwards only by the added clause exception and the docs/presets path fix, which do not touch those evals' behaviour, and they were not rerun. (2) checkInstalledPersonalDataSkill does not check the examples/pg-gdpr and examples/pg-own-preset paths SKILL.md names. Neither blocks.

run 01M9KP4JHKCTA8B2ZBZ1KZR8CS
