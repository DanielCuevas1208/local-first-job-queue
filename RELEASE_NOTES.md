# Release notes

## Recovery demonstration

This release shows how one crashed worker can cause a retry without duplicating a cooperating external effect.

- Worker A applies a simulated effect and terminates before acknowledgement.
- Worker B recovers the expired lease and records the same destination receipt.
- The append-only timeline shows `enqueued`, `leased`, `recovered`, `leased`, and `acknowledged`.
- The stale lease token cannot acknowledge the recovered job.

The demonstration uses an in-memory fake destination.
It does not claim transactional delivery to an external system.
