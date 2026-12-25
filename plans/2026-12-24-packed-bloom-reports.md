# Smaller Bloom filters in task reports

## Goals

- A task's report to the coordinator stalls for 200 ms less often.

## Background

- A finished task reports its output's join keys, as a Bloom filter when they are too many to list. One report can be several MB.
- When many tasks report at once, the coordinator's receive queue overflows, and a dropped segment waits 200 ms to be sent again. In upload tests, 4 MB bodies lost segments and bodies of 1 MB or less did not.
- In one TPC-DS SF10 run, 511 reports carried 66 MB of filters. The largest was 6.3 MB.

## Design

- Lane: Standard, with the direction pre-approved. No user-facing change, so no prototype.
- Send the filter's set words in a packed, lossless form: the gap to the word, then its bit positions when it has few bits. Use it only when it is smaller than the current forms.
- Only task reports use it. Shared filters, fragments, and the coordinator's journal keep their bytes, so the stored format doesn't change.
- Toggle: `distributed_packed_blooms`.
- Tests cover round trips at different fill rates and the size choice.

## Alternatives and why not

- Fold each task's filter to a smaller one: the merged filter needs the size for all tasks' keys, about 20 bytes per key of a task, while packing needs 4 to 5.
- A larger receive buffer: needs system settings.
