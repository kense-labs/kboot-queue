# kboot-queue

Lease-fenced durable job queue and Cron scheduler for [**KBoot**](https://github.com/kense-labs/kboot) — the 100% Pure-K full-stack web and microservices framework for the [K programming language](https://github.com/kense-labs/klang).

## Core Capabilities

- **Module**: `kboot_queue` (`kboot_queue.k`) — formally verified by `JobQueueLease.tla` and `JobChainHandoff.tla`.
- **Declarative Workers & Schedules**: Compile-time `@Job` and `@Scheduled` decorators auto-discovered via `namespace kboot_jobs`.
- **Distributed Safety**: Monotonic `lease_epoch` fencing, automatic crash lease reclaim, idempotent `enqueue_unique`, atomic parent→child chaining (`enqueue_chain_next`), exponential backoff retries, atomic job batches, dead-letter queue replay, and 5-field Cron evaluation.

## Development & Testing

Mounted as a Git submodule at `packages/kboot-queue` inside [`kense-labs/kboot`](https://github.com/kense-labs/kboot):

```bash
git clone --recursive https://github.com/kense-labs/kboot.git
cd kboot/packages/kboot-queue
k test --locked
```

## License

MIT © Kense Labs
