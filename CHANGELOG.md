# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the `[Unreleased]` section
and released version entries are managed with [changesets](https://github.com/changesets/changesets). See
[`.changeset/README.md`](.changeset/README.md).

## [Unreleased]
## [0.1.0-beta.0] - 2026-12-25

### Minor Changes

- [#1](https://github.com/bielu/bielu.wolverine/pull/1) [`cf314d1`](https://github.com/bielu/bielu.wolverine/commit/cf314d137abf202275852bc6f9d08c65941f3500) Thanks [@bielu](https://github.com/bielu)! - Add `Bielu.Wolverine.Kafka.Confluent`, a proof-of-concept Kafka transport for Wolverine 7 on the Confluent.Kafka 4.4 client (preview): publishing and listening on topics, batched sending, envelope metadata in record headers, offsets committed only up to the oldest unfinished record, and topic provisioning.

- [#2](https://github.com/bielu/bielu.wolverine/pull/2) [`1eba5eb`](https://github.com/bielu/bielu.wolverine/commit/1eba5ebc1c50462866b7b2ba2ca76f37db9dfe80) Thanks [@bielu](https://github.com/bielu)! - Move `Bielu.Wolverine.Kafka.Confluent` from Wolverine 7.0.0-rc.5 to stable Wolverine 7.4.3, and run its listener on Wolverine's shared receive loop. The listener now reports its loop's health and backs off when Kafka refuses its permissions. Fixes a stop during a poll error that threw and left the consumer open, a consumer that could close while a handler was still running, offsets never committed again after a failed commit or a stop during a handler, records skipped when the receiver failed partway through a polled batch, and a topic routing rule added twice when resource setup runs before the host starts. The package has its own nuget.org page.

