## Project Context

- Project name: Node Journal.
- Node Journal is a durable journal for important Docker events produced by
  `node-agent`.
- Severity is a first-class stored attribute so events can be filtered without
  reparsing payloads.
- The default event retention period is 30 days. Retention must remain
  configurable.
- The service must remain deployable with independently scalable read and write
  processes. This does not require separate codebases or duplicated domain logic.

## Project Rules

- Before modifying code, read this file in full.
- Before starting a coding task, inspect the frontmatter of every
  `.ai/rules/*.md` file. Load each rule whose frontmatter applies to the task and
  files being changed.
- In the first progress update, briefly state which repository instructions and
  `.ai` rules were loaded.
- Do not connect Node Journal directly to the Docker Engine API. Docker event
  collection belongs to `node-agent`; Node Journal receives events through its
  ingestion contract.
- Treat event payloads as untrusted input. Validate sizes and required fields,
  never execute payload content, and never log secrets or credentials.
- Preserve event identity, source timestamps, ordering metadata, and schema
  compatibility. Retries must not create duplicate journal entries.
- Retention cleanup must be bounded and observable. Do not make partitioning or
  storage-engine assumptions unless they are documented by an approved
  architecture decision.
- Keep read and write responsibilities separable at composition/runtime
  boundaries while reusing the same domain models and persistence contracts.
- For Go changes, run `make check` before finishing when that target exists.
  Otherwise run `go test ./...`, `go vet ./...`, and the repository linter when
  configured. Report any check that could not run and why.
- If instructed to create a pull request, assign appropriate repository labels.
  Use only labels declared in `.github/labels.yaml` and accepted by
  `.github/workflows/pr-labels.yaml`.

## Pull Request Descriptions

- Every pull request description must include `## User-facing changes` and
  `## Events`.
- Under `User-facing changes`, describe observable behavior or write `None`.
- Under `Events`, describe added, changed, or removed event contracts, severity
  rules, ingestion behavior, retention behavior, and query visibility. Write
  `None` only after reviewing the actual diff.

## Conventional Commits

- Commit messages and pull request titles must follow Conventional Commits.
- Use `<type>[(scope)]: <description>` with a lowercase type and a concise
  English imperative description.
- Examples: `feat: add event ingestion`, `fix: deduplicate retries`,
  `docs: document retention`.

## Maintainer Approval and Architecture Decisions

Agents must resolve material ambiguities with the maintainer before
implementation and must not make architectural decisions without explicit
approval.

- Identify unclear requirements, expected behavior, acceptance criteria, and
  constraints before implementing.
- When alternatives materially change public contracts, persistence, delivery
  guarantees, deployment topology, or operational cost, explain the options and
  trade-offs, recommend one, and request a decision.
- Do not introduce cross-component dependencies, transfer responsibilities, or
  change architectural contracts merely to minimize a diff.
- Routine local implementation and refactoring decisions are allowed when they
  preserve established behavior and boundaries.

When in doubt, propose concrete options and ask before implementing.

## Rule Frontmatter

Every file under `.ai/rules/` must start with YAML frontmatter delimited by
`---`. Supported fields are:

- `name` — stable, human-readable rule identifier.
- `description` — short explanation of the rule's scope.
- `globs` — YAML list of file patterns matched against repository-relative
  paths.
- `apply` — activation policy. `always` loads the rule for every task;
  `by file patterns` loads it when at least one changed or inspected file matches
  `globs`.
- `alwaysApply` — optional compatibility flag. When `true`, it takes precedence
  over `apply` and `globs` and makes the rule always active.

Rules with `apply: by file patterns` must declare at least one glob. If
frontmatter is missing, invalid, or ambiguous, do not silently guess whether the
rule applies: report the problem and ask the maintainer how it should be handled.
