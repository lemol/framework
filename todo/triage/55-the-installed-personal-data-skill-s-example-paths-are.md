---
title: The installed personal-data skill's example paths are checked
tags: [nitpick]
caused_by: 01M9KP4JHKCTA8B2ZBZ1KZR8CS
---
A follow-up from framework:46's approval (review attempt 01M9KR2CN42GS30F3QBM0PJWA6, residual 2): `checkInstalledPersonalDataSkill` in `test/fixtures/git-consumer.test.ts` reads every `docs/…\.md` that `skills/personal-data/SKILL.md` names in the installed package. It does not check the `examples/pg-gdpr` and `examples/pg-own-preset` paths SKILL.md also names, so if one of those is renamed, nothing fails.

Fix: have the check also resolve every `examples/…` path SKILL.md names, either in the installed package or as a repository link, whichever the skill means. A missing pin, not seen going wrong.
