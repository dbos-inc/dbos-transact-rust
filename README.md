<div align="center">

# DBOS Transact: Postgres-Native Durable Execution

#### [Documentation](https://docs.dbos.dev/rust/programming-guide) &nbsp;&nbsp;•&nbsp;&nbsp; [API reference](https://docs.rs/dbos) &nbsp;&nbsp;•&nbsp;&nbsp;  [Examples](https://docs.dbos.dev/examples) &nbsp;&nbsp;•&nbsp;&nbsp; [Github](https://github.com/dbos-inc) &nbsp;&nbsp;•&nbsp;&nbsp; [Discord](https://discord.com/invite/jsmC6pXGgX)
</div>

---

> [!NOTE]
> **DBOS Transact for Rust 0.7 is expected to be the final release before 1.0.** We don't
> expect further breaking changes before 1.0, after which DBOS for Rust will follow a
> [standard SemVer deprecation policy](https://semver.org/#how-should-i-handle-deprecating-functionality).

## What is DBOS?

DBOS is an open-source Rust library for Postgres-native durable execution.
Essentially, it helps you write long-lived, reliable code that can survive crashes, restarts, and failures without losing state or duplicating work.

As your workflows run, DBOS checkpoints each step they take in a Postgres database.
When a process stops (fails, intentionally suspends, or a machine dies), your program can recover from those checkpoints to restore its exact state and continue from where it left off, as if nothing happened.

In practice, this makes it easier to build reliable systems for use cases like AI agents, data synchronization, payments, or anything that takes minutes, days, or weeks to complete.
Rather than bolting on ad-hoc retry logic and database checkpoints, DBOS workflows give you one consistent model for ensuring your programs can recover from any failure from exactly where they left off.

This library contains all you need to add durable workflows to your program: there's no separate service or orchestrator or any external dependencies except Postgres.
Because it's just a library, you can incrementally add it to your projects.
And because it's built on Postgres, it natively supports all the tooling you're familiar with (backups, GUIs, CLI tools) and works with any Postgres provider.

## Getting started

To get started, follow the [quickstart](https://docs.dbos.dev/quickstart) to install this open-source library and connect it to a Postgres database.
Then, check out the [programming guide](https://docs.dbos.dev/rust/programming-guide) to learn how to build with durable execution.

## Documentation

[https://docs.dbos.dev](https://docs.dbos.dev)

## Examples

The [demo apps](https://github.com/dbos-inc/dbos-demo-apps/tree/main/rust) are in their own repository:

- The [starter](https://github.com/dbos-inc/dbos-demo-apps/tree/main/rust/dbos-starter) is durable execution in one page: launch a workflow, crash the app mid-run, restart it, and execution resumes at the step after the last one that finished.
- The [widget store](https://github.com/dbos-inc/dbos-demo-apps/tree/main/rust/widget-store) is an online storefront that survives being killed mid-checkout.
- [Queue patterns](https://github.com/dbos-inc/dbos-demo-apps/tree/main/rust/queue-patterns) shows fair queueing, rate limits and debouncing.

## Community

If you want to ask questions or hang out with the community, join us on [Discord](https://discord.gg/fMwQjeW5zg)!
If you see a bug or have a feature request, don't hesitate to open an issue here on GitHub.
If you're interested in contributing, check out our [contributions guide](./DEVELOPING.md).






