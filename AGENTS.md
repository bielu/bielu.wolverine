# AGENTS.md

Guidance for AI coding agents working in this repository. Human contributors should also read [CONTRIBUTING.md](./CONTRIBUTING.md).

## What this project is

Community extensions for [Wolverine](https://wolverinefx.net). Today that is one package,
`Bielu.Wolverine.Kafka.Confluent`: a Wolverine 7 Kafka transport on the Confluent.Kafka 4.4 client (preview).
See [README.md](./README.md) for what it supports and what it does not.

## Repository layout

The solution is `src/Bielu.Wolverine.slnx`. Everything, tests and examples included, lives under `src/`.

| Path | Purpose |
|------|---------|
| `src/Bielu.Wolverine.Kafka.Confluent/` | The transport: `ConfluentKafkaTransport`, `ConfluentKafkaTopic`, configuration expressions; `Internal/` holds the listener, senders and offset tracking |
| `src/Bielu.Wolverine.Kafka.Confluent.Tests/` | xUnit tests. Integration tests share one broker through `KafkaFixture` |
| `src/Bielu.Wolverine.Kafka.Confluent.Tests.AppHost/` | Aspire AppHost the integration tests start |
| `src/Bielu.Wolverine.Aspire.Hosting.Kafka/` | `AddApacheKafka(...)`: a plain `apache/kafka` container, not packed |
| `src/Bielu.Wolverine.Examples.*` | Example AppHost, service, service defaults and their end-to-end test |
| `assets/` | Package icon (`icon.svg`, rendered to the packed `icon.png`) |
| `scripts/` | Release tooling run by CI and `npm run version` |

## Conventions

- **Target framework:** `net10.0`, C# 14, set once in [`src/Directory.Build.props`](./src/Directory.Build.props).
- **Central package management:** all versions live in `Directory.Packages.props`; reference packages with no `Version`.
- **Version** is centralized in [`version.props`](./version.props) and written by the release tooling. Never edit it by hand.
- **Wolverine version:** `WolverineFxVersion` in `Directory.Packages.props` is the minimum supported Wolverine and the
  one the packages depend on. Try a newer one with `dotnet test -p:WolverineFxVersion=<version>`.
- **Package page:** each packable project has a `PACKAGE.md`, packed as its nuget.org readme.
- **Public API tracking:** `PublicAPI.Shipped.txt` / `PublicAPI.Unshipped.txt` next to a packable project. A public
  change that is not recorded fails the build (RS0016/RS0017).
- **Analyzers:** `Bielu.StaticCode.Analyzers` applies to every project (primary constructors, `ConfigureAwait(false)`,
  `ArgumentNullException.ThrowIfNull`, sealed internal classes, `ILogger<T>`). Test projects suppress BIELU008.
- **Aspire:** tests and examples run Kafka through Aspire. Do not use `Aspire.Hosting.Kafka`: it depends on
  Confluent.Kafka 2.x, which cannot load next to 4.4. AppHosts use `Microsoft.NET.Sdk` with `IsAspireHost`, not the
  obsolete `Aspire.AppHost.Sdk`.
- **Wolverine internals:** this package must build against Wolverine's public API only; it has no
  `InternalsVisibleTo` into Wolverine. When a feature needs an internal type, note it in the README rather than
  reaching for reflection.
- **Formatting:** governed by [`.editorconfig`](./.editorconfig). File-scoped namespaces.

## Engineering principles

- **SOLID**: one responsibility per type; the listener owns its consumer, the tracker owns offset bookkeeping.
- **DRY**: reuse `ConfluentKafkaRecords` for record/envelope conversion rather than mapping inline.
- **KISS**: prefer the simplest behaviour that keeps at-least-once delivery correct.
- **Consumer threading:** the 4.4 consumer allows one caller at a time. Every consumer call happens on the receive loop
  (Wolverine's `BackgroundReceiveLoop`), and closing waits for that loop to end.

## Code coverage

Target **70%+ line coverage** for code you add or change. [`coverlet.runsettings`](./coverlet.runsettings) applies to
every test project and measures the `Bielu.*` library assemblies only.

## Build, test, format

```bash
dotnet build src/Bielu.Wolverine.slnx
dotnet test src/Bielu.Wolverine.slnx
dotnet format --verify-no-changes src/Bielu.Wolverine.slnx
```

Integration tests need a container runtime; with Podman, set `DOTNET_ASPIRE_CONTAINER_RUNTIME=podman`.

## Testing conventions

- **xUnit** + **Shouldly**.
- Name tests `Scenario_ShouldOutcome`.
- Integration tests join `[Collection(KafkaCollection.Name)]`, use `KafkaFixture.UniqueTopic(...)` and a consumer
  group of their own, and assert through Wolverine's tracking (`TrackActivity().IncludeExternalTransports()`).

## Versioning and releases

Releases are driven by [changesets](https://github.com/changesets/changesets) (see [`.changeset/README.md`](./.changeset/README.md)).
Every PR that changes a package adds a changeset bumping `bielu-wolverine` (`npx changeset`); chore-only PRs use
`npx changeset add --empty`.

The repository is in changesets pre mode (`beta`) and publishes prereleases only, until Confluent.Kafka 4.4 is final.
Do not run `npx changeset pre exit` unless asked to release a stable version.

## Before opening a PR

1. `dotnet build` succeeds with no new warnings.
2. `dotnet test` passes.
3. `dotnet format --verify-no-changes src/Bielu.Wolverine.slnx` reports nothing.
4. A changeset is included.
5. `PublicAPI.Unshipped.txt`, `PACKAGE.md` and the README are updated when the public surface changes.
6. Target the `main` branch.
