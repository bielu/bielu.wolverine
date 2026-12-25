# Changesets

This folder is managed by [changesets](https://github.com/changesets/changesets). Every pull
request that changes a shipped package should include a **changeset** — a small markdown file that
records what changed and how the version should bump. CI aggregates these into an automated
"Version Packages" PR that bumps versions and updates the changelogs.

## Add a changeset

```bash
npx changeset
```

Pick the `bielu-wolverine` entry and a bump level, then write a short, user-facing summary. Every
NuGet package in this repo shares one version (`version.props`), so one bump covers the whole suite:

- `Bielu.Wolverine.Kafka.Confluent`

Bump levels follow semver:

- **patch** — bug fixes, docs, internal changes with no API impact.
- **minor** — new, backward-compatible features.
- **major** — breaking changes.

Chore-only PRs (CI, formatting, tests) can record an empty changeset:

```bash
npx changeset add --empty
```

## Pre mode

The repository is in changesets **pre mode** with the `beta` tag (`.changeset/pre.json`), so merging the
"Version Packages" PR publishes `0.1.0-beta.N`, not a stable version. It stays there while the package depends on a
prerelease of Confluent.Kafka. Run `npx changeset pre exit` only once Confluent.Kafka 4.4 is final and the package is
ready for a stable release.

## How the NuGet version is applied

Changesets is npm-native, so the NuGet suite is represented by a private placeholder package,
`bielu-wolverine` (in `build/changeset/nuget-suite`). After `changeset version` runs,
`scripts/apply-nuget-version.mjs` copies that package's new version into `version.props`
`<VersionPrefix>` and `<VersionSuffix>`, and splices its generated changelog section into the root `CHANGELOG.md`.
