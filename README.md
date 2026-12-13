# kboot-queue

Part of [**KBoot**](https://github.com/kense-labs/kboot) — the full-stack DDD web framework for the [K programming language](https://github.com/kense-labs/klang) (inspired by Laravel for Rust).

## Overview

- **Module**: `kboot_queue` (`kboot_queue.k`)
- **Description**: Durable DB-backed job queue with monotonic `lease_epoch` fencing, crash lease expiration reclaim, exponential backoff retries, atomic job batches, dead-letter queue replay, and 5-field Cron scheduler.

## Development & Testing

This repository is mounted as a Git submodule at `packages/kboot-queue` inside [`kense-labs/kboot`](https://github.com/kense-labs/kboot):

```bash
git clone --recursive https://github.com/kense-labs/kboot.git
cd kboot/packages/kboot-queue
k test --locked
```

## License

MIT © Kense Labs
