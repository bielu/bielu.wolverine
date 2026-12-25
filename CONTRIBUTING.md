# Contributing to Bielu.Wolverine

Thank you for your interest in contributing! Report security issues privately, as [SECURITY.md](./SECURITY.md)
describes. Agents and humans alike should also read [AGENTS.md](./AGENTS.md),
which lists the conventions this repository follows.

## Prerequisites

- .NET 10 SDK
- Node.js 22+ (only for changesets)
- Docker or Podman, for the integration tests and the example (with Podman, set
  `DOTNET_ASPIRE_CONTAINER_RUNTIME=podman`)

## Getting started

```bash
git clone https://github.com/YOUR_USERNAME/bielu.wolverine.git
cd bielu.wolverine
git remote add upstream https://github.com/bielu/bielu.wolverine.git
dotnet build src/Bielu.Wolverine.slnx
```

## Running tests

```bash
dotnet test src/Bielu.Wolverine.slnx
```

Coverage is collected on every run (see [`coverlet.runsettings`](./coverlet.runsettings)); Cobertura reports land
under each test project's `TestResults/`.

## Pull request process

1. Branch from `main`.
2. Make your change, with tests.
3. Run the build, the tests and `dotnet format --verify-no-changes src/Bielu.Wolverine.slnx`.
4. Add a changeset: `npx changeset` (pick `bielu-wolverine`), or `npx changeset add --empty` for chore-only changes.
5. Open the pull request against `main`.

## Release process

Versions are driven by changesets. All NuGet packages in this repository share one version, kept in
[`version.props`](./version.props) and written by `npm run version`; never edit it by hand.

- **Pull requests**: packages are built with a `-pr` suffix and not published.
- **Pushes to `main` while changesets are pending**: packages are published as `<pending-version>-beta.<timestamp>`
  prereleases.
- **Merging the "Version Packages" PR**: packages are published at the version in `version.props`, and a matching
  GitHub Release is created from [`CHANGELOG.md`](./CHANGELOG.md).

Every release is a prerelease for now: the repository is in changesets pre mode, so merging that PR publishes
`0.1.0-beta.N`. See [`.changeset/README.md`](./.changeset/README.md#pre-mode) for when to leave it.
