---
title: A skill takes an application from undeclared schemas and a rule's text to a
  preset of its own
depends_on: [45, 40]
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

