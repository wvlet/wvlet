# Default job queues in the AWS template

## Goals

- On a server from `packaging/aws/wvlet.yaml`, one org's batch must not keep other orgs waiting. Today the template writes no `queues.jsonc`, so every query waits in one line.
- Direction: one queue per org that share the slots fairly, and a separate queue for flow runs.

## Background

- The server never stops a running query to make room. Fair shares alone don't help an org that arrives when another one's long queries have every slot: an org may only take fewer slots than there are.
- `maxRunningQueries` is half the CPUs by default, which is 1 for `ServerCpus=2`. With one slot no rule can help, and weights matter from two shared slots up.
- With a queues file, flow runs take slots too, for as long as they run, even while they only wait for data. On the smallest server one waiting flow would hold the only slot. Without a file, nothing limits them.
- `maxQueuedQueries` (1000) is shared, so an org that submits 1000 queries has the queries of others refused, and scheduled runs skipped.
- The template puts everyone in the org `main` (`oidcOrg`), until someone edits it to use a claim. A queue per org alone would change nothing for them.
- Changes with `wvlet queue set` are in the job store, which the template keeps in the state bucket.

## Design

- For the operator: the queues are the setting `QUEUES` in `wvlet.yaml`, beside `SERVER` and `ACCESS`. They see them with `wvlet queue list`, try other limits with `wvlet queue set`, go back with `wvlet queue reset`, and keep them by editing `QUEUES` and deploying again.
- Limits follow the size of the server. Running at once:

  | `ServerCpus` | Queries: one org | all orgs | Flow runs: one org | all orgs | No org | Server |
  | --- | --- | --- | --- | --- | --- | --- |
  | 2 | 2 | 3 | 4 | 6 | 2 | 11 |
  | 4 | 2 | 3 | 6 | 8 | 2 | 13 |
  | 8 | 4 | 6 | 8 | 12 | 4 | 22 |
  | 16 | 8 | 12 | 16 | 24 | 8 | 44 |

  - One org may run at least as many queries as the whole server does today, so an installation with one org loses nothing. It gets 2 on the smallest server: with 1, all users of the org tie, and the oldest query goes first.
  - All orgs together get more than one org, for queries and for flow runs, so that one org never holds every slot.
  - The server's limit is the sum of its queues, so that none takes the slots of another. The same holds for the 1000 that may wait: 800 queries (400 of one org), 100 flow runs (60 of one org), and 100 in `default`.
- Inside its org, each user has a queue without limits of its own, so the users take turns. This is what helps the installations with one org.
- Users without an org go to `default`, and so do their flow runs. Anyone can ask for that queue, so it has a limit too.
- A change with `wvlet queue set` is dropped when a new `ServerCpus` changes the limit it replaced. The page says so.
- Tests: rules for every size in `aws_template.py check`. In `run`, on the smallest server, one org submits endless queries, and a query of another org, a flow run, and a query of a colleague still finish. The control without the queues file shows that the other org waits even after a slot is freed. A changed limit is still there on the second host.

## Alternatives and Why Not?

- **Parameters for each limit.** Four more parameters that few people need, and `wvlet queue set` changes them without a deployment.
- **Fair shares without a limit per org.** An org with long queries would keep every slot until one ends.
- **One line for the flow runs of all orgs.** One org's runs that wait for data would hold every slot, maybe also that of the run which writes the data.
