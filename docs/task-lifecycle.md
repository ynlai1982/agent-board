# Task Lifecycle

A task card moves through a small set of states:

- `ready`: available to claim when dependencies are complete.
- `running`: claimed by a worker lease.
- `done`: completed successfully.
- `failed_retry`: failed and eligible for another attempt.
- `needs_human`: requires manual review or intervention.
- `discord_sync_error`: local state committed but optional notification sync
  failed.

Workers claim cards atomically through `task-card claim-next`, heartbeat while
running, and finish through `task-card worker-finish`. The card store commits
the durable state first; notification adapters run after the core state update.

Task-chain cards use `TASK_HANDOFF_V1` blocks so the coordinator can advance
from implementation to review to validation without relying on session memory.
