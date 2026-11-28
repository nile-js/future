# Writing Guide

One guide for everything this project writes. Part A applies to all of it. Part B adds
rules for public writing, which readers of the README, docs, API reference, release notes
and product interface see. Part C adds rules for internal writing, which only the team
reads.

| Part | Covers |
| --- | --- |
| A. All writing | Every word below |
| B. Public writing | README files, the docs folder, API reference, release notes, interface text, error messages |
| C. Internal writing | Decision records, `context.md`, `AGENTS.md`, design and architecture docs, code comments |

The difference between B and C is what the reader knows and what we may reveal. Public
readers have no internal history and must never see how the system works inside. Internal
readers need exactly that.

---

## Part A. All writing

### A1. Purpose

Writing exists to help a reader act or understand: reduce onboarding time, preserve
intent, prevent knowledge loss, let people change the system safely. It does not exist to
market, speculate, or sound impressive.

Clarity over persuasion. Accuracy over enthusiasm. Precision over volume.

### A2. Truth

- **Code is the source of truth.** Function names, parameters, return shapes, error
  formats, limits, defaults and versions match the implementation exactly. If writing and
  code disagree, fix the writing at once.
- **Never invent or round figures.** Use exact numbers from the current source of truth.
- **Do not document assumed behaviour.** If you have not seen it in the code, confirm it
  first.
- **State only what is true now.** Do not describe a current fact by contrasting it with
  former behaviour ("the retry count is configurable" makes a reader wonder whether it
  once was fixed). Say what it does.
- **An editing pass is an accuracy pass.** When you tighten text, re-check its counts,
  names and cross-references against the code.
- **Stale writing is worse than none.** When behaviour changes, update the text or remove
  it in the same change.

### A3. What earns its place

- Every line carries a fact the reader cannot see or infer: a limit, a scope, a
  constraint, a default, who does what, what happens next.
- Cut a line restating the title or something already said on the page, narrating what a
  button obviously does, or explaining the system to the people running it.
- Cut statements true of everyone ("all requests are authenticated" on a page called
  Authentication, "values are cached" on a page called Cache).
- Cut vague calls to action with no new information ("contact us to find out more").
- If a section can be removed without losing understanding, remove it.

### A4. Say what is

State what exists and stop. Do not add what something is not ("a background job, not a
thread"), and do not point at an absent control, event, option or page ("there is no
environment option", "no separate event is needed", "this is not a button"). A reader
with no internal history has nothing to compare against, and the line can invent a hole
they go looking for. Keep an absence only when the reader must act on it ("No account is
needed to install").

Describe a thing by what happens to it. A retry "runs the call again after the delay, and
reports each attempt", not "is not a queue".

### A5. Plain words

Plain words beat jargon. The test: an engineer with no background in this project reads
it correctly the first time.

| Avoid | Use |
| --- | --- |
| utilise | use |
| leverage (as a verb) | use |
| in order to | to |
| prior to | before |
| commence | start |
| facilitate | help |
| a number of | some |
| terminate (in prose) | stop |

Two exceptions: a term already shipped as a live database column or API name (keep the
name, fix the words around it), and a precise engineering term with no plainer equal
(`invariant`, `idempotent`). Exact API names, error codes and field names are never
reworded, even when a plainer word exists.

Avoid harsh or risky words when a softer one is accurate: "stopped" over "killed",
"declined" over "refused".

### A6. Tone

- Calm, direct and factual, for a technical reader (developers and operators).
- Shorter sentences over long compound ones.
- No hype, marketing adjectives, urgency, exaggeration, emotional wording or slang.
- No emojis.

### A7. Mechanics

- **No em dashes** (U+2014). Use a comma, a colon, a hyphen with spaces, or a second
  sentence. En dashes in numeric ranges (`1–50`) are a different character and are fine.
- Avoid the word "that" in explanations; rephrase without it.
- No abbreviations in prose: "developers" not "devs", "configuration" not "config".
  Abbreviated forms are fine inside code, API names and units.
- **Numbers:** counts and sizes in digits. Compact forms (`1M`, `500K`) are for tight
  reference tables and headlines only; full digits elsewhere (`50,000`). Code examples
  keep numeric values.
- Lists of separate facts (limits, defaults, steps) go one per line as a real list, never
  folded into one run-on sentence.

### A8. Errors and durations are humanized

Anything a person reads about a failure or a wait is human.

- An error states the outcome and a next step in plain language, with no internal
  mechanics (no `polling`, `nonce`, signature verification, library names or raw error
  dumps). Logs keep the technical detail; the reader's text does not.
- Times and durations use human units ("about 2 minutes", "a few seconds"), never raw
  milliseconds or ISO timestamps.

| Internal phrasing | What the reader sees |
| --- | --- |
| Polling timeout: exceeded maximum duration | Timed out waiting for the status to update |
| Signature mismatch on envelope | Could not verify the request came from us |
| `processingTimeMs: 125000` | Processing took about 2 minutes |

### A9. Formatting

- `##` and `###` headings in order; never skip a level. Numbered sections for
  specifications only.
- Code blocks always carry a language tag, are syntactically correct, and use realistic
  data.
- `-` for unordered lists, numbers for sequential steps. Avoid deep nesting.
- **Bold** for key terms. `code formatting` for function names, file paths, endpoints,
  types, variables, fields and events. No other decoration.
- Tables are the default for structured reference (fields, types, events, controls). One
  row per item; wrap names in code formatting.
- **A formatting rule nobody checks drifts.** Wire important rules into a check (a lint
  rule, a grep, a spec check) instead of trusting reviewers.

---

## Part B. Public writing

README files, the docs folder, API reference, release notes, interface text and error
messages.

### B1. Voice: we speak to you

We speak to the reader. Use "we" for the project and "you" for the reader. Never describe
the page, the docs, or the product from the outside.

| Distant or meta | Direct |
| --- | --- |
| A complete overview of the API. Each feature links to the relevant documentation for deeper detail. | Everything you can do with the API. Each feature links to its full guide. |
| This page describes how the cache works. | The cache keeps a copy of each value until it expires or is replaced. |
| Overview of supported event types | The event types you can subscribe to and when each one fires |
| The library retries failed calls. | We retry failed calls. |
| In this guide you will learn how to... | Start with the first real fact or step. |

### B2. Altitude: keep internal mechanics out

Public writing documents observable behaviour and outcomes, never how the system
produces them. Mechanics expose architecture, drift as the system changes, and do not
help a reader. Keep out:

- Internal routing or dispatch choices ("requests are routed by a scheduler")
- Test architecture ("tests run against simulated providers")
- Verification heuristics ("values matched against the local cache")
- Internal tooling, libraries and algorithms ("we use Zod", "HMAC"). Say "validation" or
  "secure encryption", or leave it out.

When a fact matters, state it as an outcome:

| Internal phrasing | Outcome |
| --- | --- |
| Requests are routed through the shared queue when the pool is full | Requests wait when every worker is busy |
| Values go through a write-through cache with a 60 second TTL | A saved value is available immediately and is refreshed every minute |
| Input is validated with a schema at the boundary | Invalid input is rejected before it reaches your code |
| Three backends sit behind a layer 7 balancer | The service answers at one address |

### B3. Interface copy

- **Never over-explain.** Readers know what their own actions do. A page description,
  helper line or dialog body stays only if it gives a fact the reader cannot see or
  infer (a limit, a scope, a constraint).
- **Confirm dialogs and warnings** are one short sentence about the consequence.
- **Show a value once,** where it is entered. Never echo it on confirm steps, toasts or
  list rows.
- **No brackets or parentheses as asides.** Put "Optional" on its own muted line or in the
  placeholder. Use a chip for Experimental.
- **Disabled buttons say why,** inline, in one line.
- **The owner's titles and headlines** are never reworded or recoloured in a copy or
  design pass.
- **Mail goes to the address a person expects:** careers@ for jobs, support@ for help,
  legal@ for legal, sales@ for sales. Not one general address for everything.
- **Company facts** (address, domains, support hours) live in one place. Reference them;
  never restate them by hand.

### B4. What ships

- Write only about what a reader can reach today through the public API, CLI or
  interface. A type, enum value, flag or option in the code is not enough on its own.
- **No planned or in-development features** in public writing, not even labelled as
  planned. Naming an absence ("X is not yet available") is a roadmap hint too. Keep
  planned work in the internal notes file.
- **Type references are an exception.** A verbatim exported type may list values for
  planned capabilities, because consumers already see them through autocomplete.
  Reproduce it exactly; add no descriptions or use cases for those values.
- **Published roadmap items are a separate call.** New platforms, regions or integrations
  ("Coming Soon", "In pipeline") may appear at editorial discretion, as a deliberate
  choice.

### B5. Docs conventions

Applies to the docs folder.

- **State the purpose on every page.** One factual line at the top saying what the reader
  gets. No marketing adjectives, no trailing period in a one-line summary.
- **One purpose per page,** from the docs index: Getting Started, Concepts, Guides,
  Reference. Do not mix purposes on a page.
- **Headings:** `##` and `###`. Reference pages may number sections; concept and guide
  pages use plain descriptive headings. Use `---` between major sections consistently
  within a page.
- **Code examples run as written:**
  - Label blocks with the language; import from the published package, not an internal
    path.
  - Use realistic values: example keys, paths, ids and timestamps a reader can copy.
  - Show the project's result pattern where a call returns one (check the result, then
    read the value) and its listener pattern where a call returns an event source.
  - Document a stable error code (the value callers branch on), not a message text.
- **Cross-links** follow the site convention (relative or absolute). Link to the deeper
  page when a feature is summarized elsewhere. End reference and guide pages with a short
  "See Also" list when related pages exist.

### B6. Pre-publish checklist (public)

- [ ] Speaks as "we" to "you"; no sentence describes the page itself
- [ ] Every line carries a fact; nothing restates the title
- [ ] Says what is; no "there is no X" and no "not inside your app" negations
- [ ] No internal mechanics, routing choices or verification heuristics
- [ ] No planned features (verbatim type references and published roadmap lines excepted)
- [ ] Plain words; errors and durations humanized
- [ ] No em dashes, no "that" in explanations, no brackets as asides
- [ ] Every documented function, option, limit and default checked against the code
- [ ] One purpose per page; cross-links resolve

---

## Part C. Internal writing

Decision records, `context.md`, `AGENTS.md`, design and architecture docs, and code
comments. Part A applies in full. The differences:

### C1. Mechanics belong here

Internal readers need to know how the system works. Name the routing, the dependency, the
library, the algorithm and the table. A specification spells out mechanics (signing
scheme, encoding, nonce, state machine) because they are the contract for implementers.
Prose rules from Part A (em dashes, heading levels, sentence length) still apply there.

### C2. Planned work is labelled

Internal documents may describe planned work, but always under a clear label:

> Planned (Not Implemented)

Never let a plan read as current behaviour.

### C3. What a system-level document contains

- **Intent:** what problem it solves and why this solution exists
- **Responsibilities:** what the component owns
- **Non-goals:** what it explicitly does not do
- **Constraints:** performance limits, platform assumptions, runtime boundaries
- **Failure modes:** known failure scenarios, error handling, recovery expectations

Architecture without documented constraints becomes unstable.

### C4. Document types

Every internal document is one of: Specification, Concept, Guide, Decision Record, or
Reference. Do not mix purposes in one document. Decision records may name a rejected
alternative; public writing may not.

### C5. Specific files

- **`context.md` is not a history log.** It holds rules, invariants, traps and decisions,
  written where the subject lives. Correct a rule in place instead of appending a newer
  version; dated session narratives belong in git.
- **Code comments** explain why, not what, and only where intent is unclear.
- **Run the project's checks** (tests, typecheck, lint, any spec check) before publishing
  prose which references behaviour.

### C6. The onboarding test

A competent engineer can understand the system from the writing and start working
without anyone explaining it. If a document adds confusion, simplify it.
