# OLTP: when one writer isn't enough, and what comes next

A measurement and a design. Nothing here is built, and building any of it needs a decision first.

**Recommendation:** use more cores of the writer's machine before more machines. One CPU core of the writer is the limit for all but the smallest commits, and the log isn't. If one machine is still too small after that, split the log and the rows by key range and keep one order of versions.

## Goals

- Know how many commits one writer takes, and what stops it.
- Choose a design for writes on several machines, with a checked model, so that the work can start when someone needs it.

## What one writer does today

Blind writes of 100-byte rows with random keys, under snapshot isolation, on a DGX Spark (`spark-71f5`, 20 cores, NVMe, 24 GB heap) with nothing else running. Clients run in the store's process, and each writes its own keys, so no commit conflicts. The numbers are commits/s, the mean of two rounds of 4 s. The rounds differ by up to 21%, and by 40% for 1,000 rows with 256 clients and 3 nodes. "3 nodes" are log nodes behind HTTP on the same host and disk, so a real network adds its round trip.

| Log | Rows per commit | 1 client | 16 | 64 | 256 |
| --- | ---: | ---: | ---: | ---: | ---: |
| none (in memory) | 1 | 66,500 | 164,000 | 170,000 | 166,000 |
| none (in memory) | 10 | 19,700 | 24,200 | 23,500 | 27,400 |
| none (in memory) | 100 | 1,500 | 2,410 | 2,530 | 2,620 |
| none (in memory) | 1,000 | 240 | 270 | 280 | 260 |
| local disk | 1 | 670 | 6,040 | 26,200 | 79,300 |
| local disk | 10 | 690 | 6,340 | 12,500 | 18,800 |
| local disk | 100 | 480 | 1,800 | 2,210 | 2,530 |
| local disk | 1,000 | 170 | 250 | 250 | 260 |
| 3 nodes | 1 | 410 | 3,580 | 14,200 | 52,600 |
| 3 nodes | 10 | 420 | 3,560 | 11,100 | 16,200 |
| 3 nodes | 100 | 330 | 1,520 | 2,030 | 2,140 |
| 3 nodes | 1,000 | 130 | 220 | 210 | 260 |

- **Small commits wait for the log.** With 16 clients and one row each, the log thread is in its sync nearly all the time, and the sequencer is idle for over 90%. One append is in flight at a time, so a commit waits for up to two. More clients make larger groups, and commits/s grow with them up to 256 clients, where the sequencer still idles for 40% to 50% of the time.
- **Without a log, the sequencer ends at about 170,000 commits/s** of one row.
- **Larger commits wait for the sequencer's one thread**, from 100 rows per commit with 16 clients, or 10 rows with 256. With a log it ends at 150,000 to 320,000 rows/s, and spends 39% to 64% of its time on the conflict check and 24% to 35% on applying rows to the memtable. The log thread is then idle for 68% or more of the time. At 100 bytes per row this is at most 32 MB/s, far from what a disk or a network takes.
- **Large commits hold up all others.** One of 1,000 rows takes the sequencer about 4 ms.

So splitting the log over machines would help none of these cases. Small commits need larger groups or more appends in flight, and the others need more CPU.

## Would more cores help?

The check and the apply can be split by key range over threads, each with its own resolver and memtable. This measures only that part, in rows/s, on the same machine: groups of 16 to 128 commits, where all threads wait for each other after the check and after the apply. It has no log, no clients, and no reads, so a store would gain less.

| Rows per commit | 1 thread | 2 | 4 | 8 | 16 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 195,000 | 300,000 | 189,000 | 112,000 | 50,500 |
| 10 | 295,000 | 518,000 | 536,000 | 400,000 | 226,000 |
| 100 | 295,000 | 727,000 | 1,330,000 | 1,790,000 | 1,840,000 |
| 1,000 | 316,000 | 706,000 | 1,590,000 | 2,710,000 | 2,950,000 |

Four threads take 1.8 times the rows of one with 10 rows per commit, and 4.5 to 5 times with 100 or more. More than four times is probably because each thread also has smaller tables to search, which was not measured. Commits of one row gain 1.5 times from a second thread and lose with more, since the threads then mostly wait for each other. The mean of two rounds of 2 s; for one row and 2 threads they differ by 22%, else by up to 14%.

`CommitProbe scale` and `CommitProbe split` in the benchmarks of `wvlet-oltp` give the numbers of both tables.

## Two designs for several machines

**A: one order of versions, with the log and the rows split by key range**, as in FoundationDB. One sequencer checks each commit and gives it the next version. The log of each key range, on three nodes as today, takes the part of the commit that writes there. A server per range applies its log and answers reads at a version.

**B: one log per key range, with two-phase commit across them**, as in TiKV and TiCSE. Each range has its own writer and its own order. A commit over several ranges locks its keys in each, and is decided by a record in one of them. Timestamps from a common source order the commits.

| | A: one order | B: two-phase commit |
| --- | --- | --- |
| Round trips of a commit in one range | client to sequencer, and to the range's nodes with a sync: 2, as today | 2, and 1 or 2 for timestamps |
| Round trips of a commit over ranges | the same 2: the nodes of all ranges sync at the same time | the prepare and the decision each sync in turn: 2 more, or none more with asynchronous commit, whose recovery is harder |
| Limit | the sequencer: about 170,000 commits/s today | none in principle, except the source of timestamps |
| When a range loses its writer or its nodes | **all commits stop** until a new writer has recovered every range, 12 to 13 s with today's default `takeover` | only commits in that range stop |
| Recovery | seal the logs of all ranges, and keep the versions up to the first one that misses a part | each range by itself. Then readers and writers resolve the locks of clients that died |
| Moving a key range | from a version M on, the parts go to the new log. The new server opens a checkpoint and reads the old log up to M. No transaction fails | data and locks move together, and prepared transactions wait or fail |
| Serializable transactions, today's default of the store | as today: the sequencer checks what was read | each range must check or lock what was read there until the decision |
| What users see | the same errors as today | also waits for locks of others, and errors after a client died |

What stays of the proofs and of the code:

| | A | B |
| --- | --- | --- |
| Check of a commit (`Commit.lean`, `Pipeline.lean`) | stays. `resolvers_decide_same` already covers checks split by key range | new: there is no single log |
| Epochs of the log (`Epoch.lean`) | stay per range, with a cut at recovery added | stay per range |
| Runs, checkpoints, and replicas (`Compaction.lean`, `Replica.lean`) | stay, per range | stay, per range |
| History marks, mirror, fresh reads (`History.lean`, `Mirror.lean`, `FreshRead.lean`) | stay: they need dense versions in one order. The mirror merges the parts of each version | new: a cut needs a timestamp that every range has passed |

**A is the better fit.** Everything that reads the store relies on one order of versions, serializable transactions stay as they are, and a commit over two ranges costs what one in a single range does. Its price is that a failure anywhere stops all commits for a while, and that the sequencer remains a limit. B is right for many independent tenants on many machines, where most commits stay in one range. Wvlet has one store per database for that.

## Design A in more detail

- **Parts.** Each part of a commit names its version and all ranges that the commit writes. A range that a commit doesn't write gets nothing.
- **Acknowledging.** A commit is visible and acknowledged once its parts, and those of all versions before it, are on a majority in their ranges. Many versions may be on their way at once.
- **Recovery.** A new writer takes an epoch and seals a majority of the nodes of every range. It keeps the versions up to the first one that misses a part, and drops the rest. All ranges must hold the kept log in the new epoch before the writer opens.
- **Reads.** A transaction reads all ranges at one version that the sequencer gave out. A range that isn't there yet waits.

[`OltpSplitLog.qnt`](../formal/quint/OltpSplitLog.qnt) checks this for two ranges, up to three writers, and commits over one and both ranges, in every order of steps: a reader sees a commit in both ranges or in neither, also when it reads them from two writers, and no visible or acknowledged commit is lost. Four variants, each without one of these rules, fail. [`SplitLog.lean`](../formal/WvletFormal/Oltp/SplitLog.lean) proves the rule of the recovery for any number of ranges. Neither covers moving a range, truncation, or checkpoints.

## Size of the work

| Step | What it brings | Size |
| --- | --- | --- |
| 1. Check and apply on several threads of the writer | at most 1.8 to 5 times the rows/s for commits of 10 or more rows, on one machine. Little or no gain for commits of one row. No change of the stored format, and none for users | about 2 PRs, on the commit path. The model allows it: `extra_rejections`, `resolvers_decide_same` |
| 2. Several appends in flight | more small commits/s with few clients, most of all with log nodes | 1 or 2 PRs, with changes of `Pipeline.lean` and of what an open may cut from the local log |
| 3. A log per key range on the log nodes | more bytes/s than one set of nodes takes. No need for it was measured | 3 or 4 PRs. A new record layout, and the cut in `Epoch.lean` |
| 4. Range servers on several machines | rows and reads beyond one machine | the largest part, 5 or more PRs: transactions that read over the network, routing, and the failure of one server |
| 5. Moving key ranges | balance without a restart | 2 or 3 PRs |

Steps 1 and 2 each help on their own. Steps 3 to 5 make sense only together, and once a store has outgrown a machine in rows, in reads that client replicas can't take, or in writes after step 1.

## Alternatives and Why Not?

- **Two-phase commit now**, since TiCSE and TiKV show that it works: see the table. It would replace the check, the mirror, and most proofs.
- **Several stores, one per part of the data:** works today, without transactions across them.
- **Several writers of one log**, each checking its commits against what others appended: conflicts are found only after a round trip to the log, and the log still has one order.
