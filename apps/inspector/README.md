# Inspector

A viewer for a system built on `@lemol/framework`: what its code declares,
and what a run of it did. It reads bundles, the JSON `describeSystem` and
`exportRecording` produce, and draws them. It never connects to a store.

```sh
bun serve.ts bundle.json   # the inspector on this machine, over what you name
bun run dev                # http://localhost:4600, bundles from ./data, reloading as the app's code changes
bun run build              # the same pages as files, in ./dist
bun run page               # a system and the inspector as one page, in ./dist-page, served to look at
bun run page bank          # the same, of the bank's playground
bun run check              # typecheck and tests
```

## Serving it on this machine

`serve.ts` starts the inspector over what it is given and says where:

```sh
bun apps/inspector/serve.ts bundle.json
bun apps/inspector/serve.ts description.json recording.json
bun apps/inspector/serve.ts out/
bun apps/inspector/serve.ts http://localhost:4700/_inspect
bun apps/inspector/serve.ts
```

A file is a bundle, or a description and the recordings of the system it
names. A directory is every `*.json` in it. An address is where a running
system mounts `inspectHandler`, and is followed as under "Following a running
system". Any number of them, in any order; what is named is all that is
shown, and with nothing named it shows the bundles the app ships with. From
the framework's root, `bun run inspect` is the same command, and it can be
called from any other directory by its path: a relative path is read from
where the command was called.

- It listens on this machine alone (`127.0.0.1`), since a page can act on a
  system it follows and takes in whatever file is handed to it.
- The port is 4600. When something answers there already it takes a free
  one and says which; `--port` (or `PORT`) names one, which is refused when
  taken, and `--port 0` asks for any.
- A file is read again when it changes, and a directory when a `*.json` in
  it does: run the system again and reload the page. A file that stops being
  what an export writes is named in the terminal, and the pages keep the
  last read that held.
- `--open` opens the address in the browser.
- What is wrong with what it was given is said in one line, and nothing is
  served.

## What it shows

From a description, which is the code's own declarations:

- **Model**: commands, the events they store, and what reads them, as a flow
  or in lanes. A command is drawn to an event only where a spec, a recording
  or an exploration saw it store one.
- **Catalog**: every command and event with its fields, every read model with
  the operations it answers.
- **Privacy map**: each declared personal field, whose it is, how it is
  protected and how long it is kept, with what is left open first.
- **Lifecycles**: the framework's own state machines.
- **Aggregate**: its phases, and a matrix of phase by command with what the
  rules decide and where that was seen.

From a recording, which is one run:

- **Log**: every event in order beside the core, the whole log as strata on a
  depth scale. Refusals, erasures, deletions and seals are told where they
  happened.
- **Conversation**: everything stored under one correlation id, as a sequence
  and as a waterfall of spans.
- **Stream**: one stream version by version, with the state each event left.
- **Subjects**, **Integrity**, **Operations**.

## Values are masked

A recording is exported masked unless the export says otherwise: a value at a
declared personal path is replaced by its category and its state. The viewer
draws that state as a hatch, the same one everywhere, decoded by the legend
in the rail: stippled is personal and in the clear, cross-hatched is sealed,
one diagonal is kept apart, an open dashed box is erased, ruled is archived.

## Part of a log

A store too large to tell whole exports a recording with a `scope`: some
streams, the latest events, or both. Every page that shows such a recording
says so in its head, with where the whole log stood: `part of the log:
latest 200 events, log at 187,219`. Its counts and its first position are
those of the part. The core draws the part from its first event to its
last, and each run of positions left out as one hatched bed: the recording
does not say what lies there.

## Bundles

`INSPECT_DATA` names the directory of bundles; it defaults to `./data`, which
holds those made by the framework's examples. To make them again, from the
framework's root (the `pg-` ones need Postgres, at `DATABASE_URL`):

```sh
INSPECT_OUT=apps/inspector/data bun examples/sqlite-monolith/main.ts    # bank
INSPECT_OUT=apps/inspector/data bun examples/sqlite-forget/main.ts      # customers
INSPECT_OUT=apps/inspector/data bun examples/pg-monolith/main.ts        # bank-pg
INSPECT_OUT=apps/inspector/data bun examples/pg-tamper/main.ts          # sealed-bank
INSPECT_OUT=apps/inspector/data bun examples/pg-forget/main.ts          # customers-pg
INSPECT_OUT=apps/inspector/data bun examples/pg-retention/main.ts       # retention
INSPECT_OUT=apps/inspector/data bun examples/pg-distributed/main.ts     # bank-distributed
```

Each is a tour of one part of the framework: `sealed-bank` of a log altered
and an event deleted behind its seals, `customers-pg` of forgetting,
restricting and correcting, `retention` of three years on a test clock with
a rule, a deferral and a legal hold, `bank-distributed` of an API and three
workers, recorded once while two messages wait in a queue.

Any system can write its own: `describeSystem` and `exportRecording` return
plain data, and a bundle is `{ description, recordings }` as JSON.

## A system of your own

A system exports itself with `describeSystem` and `exportRecording`, as the
framework's README shows under "Seeing a system". What they return, written
as JSON, is all the inspector reads. Four ways in:

- **The serve command.** The inspector on this machine over your files,
  read again as they change: see "Serving it on this machine".

  ```sh
  bun apps/inspector/serve.ts description.json recording.json
  ```

- **A report.** Pages as files, for any server of files to serve from its
  root. Give it a bundle, or a description and the recordings of the system
  it names, in any order:

  ```sh
  bun apps/inspector/report.ts description.json recording.json --out report
  ```

- **The home page.** With the server running, choose the same files in the
  panel at the foot of the home page, or drop them on it. The server reads
  them and keeps them in memory until it stops: nothing is written and
  nothing is sent on. A file that is not what an export writes is refused,
  with its name and the reason.
- **The data directory.** A bundle saved as `<name>.json` in `INSPECT_DATA`
  is shown from the next start.

## Following a running system

`INSPECT_LIVE` names where a running system mounts `inspectHandler`; several
addresses are separated by commas. From the framework's root:

```sh
INSPECT_SERVE=4700 bun examples/sqlite-live/main.ts
INSPECT_LIVE=http://localhost:4700/_inspect bun --cwd apps/inspector dev
```

The system is listed beside the bundles and read again for every page. On a
recording's pages a control in the head says `following`: when the system's
stream says the recording moved, the page's head, body and rail are replaced
where they stand, new rows are marked, and a reader at the foot of the log
stays at its foot. Pressing the control pauses it and counts what has
happened since. A system that stops answering keeps what the last read
showed, marked unreachable; one that never answered is named on the first
page. The inspector's server does the asking and passes the stream through,
so the browser never needs the system's address, and the endpoint needs to
allow no other origin. Without script the page is the recording as it was
read when the page was made. The static build holds bundles only.

## Acting on a running system

A system that passes `actions` to `inspectHandler` gets one more page, Act,
listed under Playground in the rail. Each action is drawn as a form of the
fields its schema declares — one form per command for a dispatch — with a
second button, where the action can answer it, that asks what it would do
and stores nothing. From the framework's root:

```sh
INSPECT_SERVE=4701 bun examples/sqlite-playground/main.ts
INSPECT_LIVE=http://127.0.0.1:4701/_inspect,http://127.0.0.1:4701/_fork bun --cwd apps/inspector dev
```

A form posts to the inspector's own server, which asks the system and
answers with the page again: what was typed is left in the form, and what
came of it — done, refused and by which rule, or not sent — is told in the
card that asked. It needs no script. The inspector sends on only what comes
from its own pages; the system decides what an action is, and whoever can
reach either can ask for every one. Offer actions over a store that is
thrown away.

A field that is neither text nor a number — a struct, a list, a union of
structs — is typed as JSON in its own box, and what is typed there that is
not JSON is sent as the text it is. A form with a nested or repeated field
takes its whole input as JSON.

The playground offers the bank's commands, a read model to catch up or to
step one event at a time, archiving and tombstoning, sealing, tampering and
verifying, an account's path as a spec, and, over customers whose names are
sealed and whose addresses are kept apart: register, restrict, hold, correct,
forget, a clock to send ahead and the retention sweep that then finds them
due. "What is held about a subject" names the events and the fields and
gives no value.

Forking it makes a second store, served at `/_fork` and shown as
`playground-fork` once it exists: every table as it stands, or the log cut
at a position with its read models rebuilt and its seals begun anew. Keys,
holds and the erasure ledger have no position, so a cut carries them as
they stand: a key destroyed since stays destroyed. The fork takes the same
actions, and a new fork takes the place of the last.

Two more playgrounds stay up the same way:

```sh
INSPECT_SERVE=4702 bun examples/sqlite-campus/main.ts   # rules no aggregate owns
INSPECT_SERVE=4703 bun examples/pg-playground/main.ts   # orders and their timeout, on Postgres
```

In the second nothing runs the process manager: an action steps it one event
at a time, and the cancellation it scheduled can be read under Operations,
in the queue, until a worker takes it or a payment withdraws it.

## In a page, with no server

A system and the inspector can be one page that nothing answers behind: the
store is SQLite compiled to WebAssembly, in the page's memory, the system's
rules decide there, and the pages are drawn there.

```sh
bun run build:page         # ./dist-page/campus and ./dist-page/bank: a document, one script, the WebAssembly, the stylesheet, the fonts
bun run page               # the same, then the campus served at http://127.0.0.1:4610/
bun run page bank          # the same, then the bank
```

There are two, each a directory to serve from a root of its own:

- **The campus**, the rules no aggregate owns, with a few moves already
  made. `page/campus.ts` gives `examples/campus/playground.ts`, the same
  playground `sqlite-campus` serves, stores opened on the `sql-js` driver.
- **The bank**, the playground of "Acting on a running system":
  `page/bank.ts` over `examples/bank/playground-sqlite.ts`, the one
  `sqlite-playground` serves. Names are sealed, seals are made and checked
  and a key is destroyed with cryptography in JavaScript alone. Its fork is
  a second store in the same page, listed as `playground-fork` once
  something was forked.

Either hands the handlers that come back to `page/inspector.tsx`;
`page/system.ts` is what the two share. Another system needs an entry like
theirs and a line in `scripts/build-page.tsx`.

- **A link or a form is answered in the page.** The routes and the pages are
  the server's own. Remix's `remix/spa` calls the router in the page for the
  first address and for every navigation after it, a form with its method
  and its fields, and puts what it answers in the body.
- **The system is asked as a function.** `inspectHandler` returns a function
  from a request to its answer. `mount` in `app/live.ts` follows a handler
  that runs where the inspector does: what the pages ask of its address is
  asked of the handler itself, and no request is sent. A server can follow a
  system in its own process the same way.
- **Nothing leaves the browser.** The page fetches its own files and nothing
  else; a bundle opened from the home page is read by the page.
- **Loading the page again starts the system afresh.** Nothing is kept
  between two loads.
- **There is no `following` control.** The page is the system's only writer,
  and draws each change as it makes it.
- **It needs the browser's Navigation API**, with which a script answers a
  navigation and learns which link or form began it. A browser without it is
  told so in the page, and shown nothing else.
- **Any server of files serves it, from its root**, as long as it gives the
  document for an address it has no file for: the pages' addresses are the
  inspector's own, and a reader may load one again. `scripts/serve-page.ts`
  is such a server, for this machine.

## How it is built

Every page is rendered on the server and complete without a script,
diagrams included: `@lemol/framework/inspect` writes Mermaid text and Pele
draws it to SVG where the page is rendered. The one browser entry,
`app/public/entry.ts`, adds zoom and tracing to a diagram, the core following
the reader, and a scrubber over a stream's versions.

- `app/inspect.ts` is the one edge to the framework. The served pages'
  browser entry never loads it; the page that holds the inspector does.
- `app/files.ts` reads the bundles of a directory and `app/data.ts` indexes
  one; `app/live.ts` holds what is shown, the systems it follows among them.
- `app/actions/controller.tsx` is the pages, over whatever draws them;
  `app/actions/served.tsx` is what only a server does: the whole document,
  the files beside it, a followed system's stream.
- `app/theme.ts` is the token theme, `app/styles.ts` the app's own stylesheet.
- `app/ui/` holds the shell, the shared parts and the pages.
- `scripts/pages.ts` lists every page the bundles give rise to; the tests
  fetch each and the static build writes each.
- `page/` is the inspector in a page: `inspector.tsx` runs the router there,
  and `campus.ts` and `bank.ts` are the entries that bring a system with it.
  `test/page.test.ts` holds that nothing it loads is a server's.

`INSPECT_SCHEME=light` or `dark` pins the colour scheme, for a capture or a
static build; unset, the page follows the reader's.

The static build links from the root, so serve `dist/` at the root of a host.
