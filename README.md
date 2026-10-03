# @lemol/framework

Domain-free event-sourcing primitives for TypeScript and Bun.

## Public subpaths

- `@lemol/framework/core`
- `@lemol/framework/monolith`
- `@lemol/framework/eventstore-sqlite`
- `@lemol/framework/eventstore-sqlite/bun-sqlite`

## Install from Git

```sh
bun add "git+ssh://git@github.com/lemol/framework.git#framework@0.2.0"
```

## Local composition

Keep the consumer's Git dependency unchanged and apply this only at the
composition root:

```json
{
  "overrides": {
    "@lemol/framework": "file:./repos/framework"
  }
}
```
