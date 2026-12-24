# Check the probe side before switching a join to broadcast

## Goals

- TPC-H q18 stops losing time to `distributed_verified_broadcast`, and q9 and q21 keep their gains.

## Background

- The coordinator switches a partitioned join to a broadcast when the committed build fits in memory. It doesn't look at the probe side.
- In q18 the build is all of `customer`, 45 MB at SF10. All 20 tasks read it whole to probe a few rows: 793 ms against 541 ms without the switch.

## Design

- Lane: Standard, with the direction pre-approved. No user-facing change, so no prototype.
- Estimate the probe stage's output from the committed rows of its inputs. Keep the join partitioned when all tasks' copies of the build cost more than the build plus 8 times that estimate.
- The factor of 8 allows for estimates that are too low.
- Check only when the copies pass 64 MB in total, and only when the probe's inputs have committed. Otherwise the switch works as before.
- Toggle: `distributed_broadcast_probe_check`.

## Alternatives and why not

- Lower the build's size limit: it would take the broadcast away from joins with a large probe side.
- Wait for the probe stage to commit: the switch saves time by not running that stage on its own.
