---
name: go
description: Rules for writing code in Go
globs: ["**/*.go"]
apply: by file patterns
---

## Design Principles

Prioritize SRP and cohesive responsibility boundaries; apply dependency
inversion where it improves the design. These principles do not authorize
changes to established component ownership or architecture.

### Single Responsibility Principle (SRP)

- Each component must have one clearly defined responsibility and one primary
  reason to change.
- Before modifying a component, identify its primary responsibility. If the
  requested behavior belongs elsewhere, place it in the appropriate existing
  component or extract a focused component without changing architectural
  boundaries.
- Keep components focused on a single domain concern or cohesive workflow.
- Separate unrelated responsibilities such as domain evaluation, orchestration,
  persistence, and external I/O.
- Place behavior in the component that owns the corresponding responsibility.
- Avoid god objects that accumulate unrelated methods, dependencies, and
  business rules.
- Do not split cohesive components merely to reduce file size, method count, or
  lines of code.
- Prefer extracting a focused component when an existing component accumulates
  distinct responsibilities.

### Responsibility Separation

- Before implementing a component, identify the distinct decisions it makes and
  the effects it performs.
- Separate domain decisions from orchestration and state mutations when they
  have independent reasons to change.
- Prefer focused components for independent domain rules rather than
  accumulating them in a central coordinator.
- Keep orchestration components focused on coordinating existing
  responsibilities, not implementing their business rules.
- Domain decisions should be independently testable without unrelated side
  effects.
- Do not introduce additional layers when responsibilities are already
  cohesive.

### Dependency Inversion

- Business logic must not depend directly on infrastructure implementation
  details.
- Respect existing component boundaries and dependency contracts.
- Prefer constructor injection for external dependencies.
- Reuse existing interfaces and abstractions before introducing new ones.
- Do not introduce interfaces solely for mocking or hypothetical extensibility.

### Simplicity

- Prefer simple, cohesive components over additional abstraction layers.
- Avoid components that merely delegate calls without owning meaningful
  behavior.
- Do not introduce abstractions without a concrete need.
- Refactoring must preserve existing architectural boundaries unless explicitly
  approved.
- Before completing a Go implementation, review changed components for mixed
  responsibilities, unnecessary abstractions, redundant interfaces, dependency
  direction violations, and behavioral contract changes. Simplify where
  possible without changing established architecture or expanding scope.

## Docker Event Boundary

- Node Journal must not connect directly to the Docker Engine or Docker Swarm
  API.
- Docker event collection belongs to `node-agent`. Node Journal receives events
  only through its ingestion contract.
- Docker SDK data types must not leak into Node Journal domain models or public
  ingestion/query contracts. Persist normalized journal data instead of raw SDK
  objects.

## Comments

- Each interface method must have a comment.
- Each exported struct field must have a comment.

## Database and SQL

- Build SQL queries in Go using `github.com/doug-martin/goqu/v9` (goqu). Use the
  appropriate dialect, `Prepared(true)`, and bound arguments for dynamic values.
  Do not build queries by concatenating or formatting SQL strings.
- Follow the Model Repository pattern: keep domain models separate from
  persistence and encapsulate database reads and writes in repositories.
- Application services, ingestion handlers, and query handlers must access
  persistence through repository methods rather than constructing or executing
  SQL directly.
- Reuse repository contracts and transaction abstractions. Use `goqu.L` only for
  SQL expressions the builder cannot express and never interpolate dynamic
  values into it. Raw SQL migration files are exempt.
- Keep retention deletion bounded. Do not introduce partition-specific SQL until
  partitioning is explicitly approved and documented.

## Go Logging Rules

- Always use the `log/slog` standard library for logging.
- Keep logs structured using key-value pairs; use JSON output where appropriate.
- When logging an error, use `slog.ErrorContext`.
- Always log with a Go context. Use `slog.InfoContext` instead of `slog.Info`.
- Never log secrets, credentials, personally identifiable information, or raw
  event payloads that may contain them.

## Go Testing

- Use `github.com/stretchr/testify/assert` for non-stopping assertions.
- Use `github.com/stretchr/testify/require` for assertions that must stop the
  test.
- Prefer table-driven tests.
- Cover duplicate delivery, ordering metadata, retention boundaries, and
  separate read/write runtime wiring when those behaviors are affected.

### Mocking

- Do not write handwritten fakes, stubs, or mocks when the task requires mocking
  dependencies.
- Use `go.uber.org/mock/gomock` and generated mocks.
- Place generated mocks next to the package that owns the mocked interface.
- Do not introduce ad-hoc test helper types that imitate production interfaces
  unless explicitly requested.

## Configuration

- Runtime configuration is loaded from YAML. Keep configuration types, defaults,
  and validation together in the configuration package.
- When changing configuration, update the relevant documentation and deployment
  examples in the same task.
- Load sensitive values from mounted files or an approved secret provider; never
  log secret values.

## Event Contracts

- Treat ingestion payloads as untrusted data and enforce explicit size and field
  validation.
- Preserve event identity, source timestamps, ordering metadata, and severity as
  explicit typed fields.
- Keep schema changes backward compatible unless a breaking change is explicitly
  approved.
- Update public contract documentation and generated schemas together with
  relevant code changes.

## Structure Initialization

- Use default initialization for DTOs.
- Use constructor functions such as `New{StructName}` for service components.
- Do not repeat dependency validation inside structure methods.
- Do not add nil guards for injected dependencies.
- All injected dependencies are mandatory unless explicitly documented as
  optional.
- Never mask wiring errors with fallback behavior.

## Tracing

- Define application-owned OpenTelemetry span and span-event attribute keys in
  one shared tracing package using `attribute.Key`.
- Reuse shared tracing keys; do not introduce inline string literals or duplicate
  existing application-owned keys locally.
- Preserve semantic value types: record counts and durations as numeric
  attributes instead of strings.
- Record errors consistently through the project's shared tracing helper once it
  exists.
