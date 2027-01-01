/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.cli

import wvlet.lang.api.v1.job.QueueInfo
import wvlet.lang.api.v1.job.QueueLimitsRequest
import wvlet.lang.api.v1.job.QueueRequest
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option

/**
  * The `wvlet queue` group, shared by the JVM, npm, and Native CLIs: shows the job queues of a
  * wvlet server, and changes their limits
  */
class WvletQueueCommand(opts: WvletCliGlobalOption):

  @command(description = "Show the usage of queue commands", isDefault = true)
  def help: Unit = println(
    "Usage: wvlet queue list | show <queue> | set <queue> [--max-running n] [--max-queued n]" +
      " [--weight n] [--priority n] | reset <queue> (with --server <url> or -p <profile>)"
  )

  @command(description = "List the queues with their limits and what runs and waits in them")
  def list(server: WvletProjectServerOption): Unit =
    WvletJobCommand.withClient(server) { client =>
      client.QueueApi.listQueues.queues.foreach(q => println(WvletQueueCommand.describe(q)))
    }

  @command(description = "Show one queue")
  def show(
      server: WvletProjectServerOption,
      @argument(description = "Queue, such as batch/etl")
      queue: String
  ): Unit =
    WvletJobCommand.withClient(server) { client =>
      println(WvletQueueCommand.describe(client.QueueApi.getQueue(QueueRequest(queue))))
    }

  @command(description = "Change the limits of a queue while the server runs (server admins only)")
  def set(
      server: WvletProjectServerOption,
      @argument(description = "Queue, such as batch/etl, or / for the whole server")
      queue: String,
      @option(prefix = "--max-running", description = "Jobs running at once, 0 to hold them all")
      maxRunning: Option[Int] = None,
      @option(prefix = "--max-queued", description = "Jobs waiting at once")
      maxQueued: Option[Int] = None,
      @option(prefix = "--weight", description = "Share of the slots against the queues beside it")
      weight: Option[Int] = None,
      @option(prefix = "--priority", description = "Queues with a higher priority go first")
      priority: Option[Int] = None
  ): Unit = change(server, QueueLimitsRequest(queue, maxRunning, maxQueued, weight, priority))

  @command(description = "Go back to the configured limits of a queue (server admins only)")
  def reset(
      server: WvletProjectServerOption,
      @argument(description = "Queue, or / for the whole server")
      queue: String
  ): Unit = change(server, QueueLimitsRequest(queue, reset = true))

  private def change(server: WvletProjectServerOption, request: QueueLimitsRequest): Unit =
    WvletJobCommand.withClient(server) { client =>
      println(WvletQueueCommand.describe(client.QueueApi.setLimits(request)))
    }

end WvletQueueCommand

object WvletQueueCommand:
  /** One line of `wvlet queue list`: `batch  2/4 running  0/100 queued  weight 1  priority 0` */
  def describe(q: QueueInfo): String =
    def of(n: Int, limit: Option[Int]) = s"${n}${limit.map(l => s"/${l}").getOrElse("")}"
    val name                           =
      if q.path.isEmpty then
        "(all)"
      else
        q.path
    Seq(
      name,
      s"${of(q.running, q.maxRunning)} running",
      s"${of(q.queued, q.maxQueued)} queued",
      s"weight ${q.weight}",
      s"priority ${q.priority}"
    ).appendedAll(q.target.map(t => s"target ${t}"))
      .appendedAll(q.pool.map(p => s"stages on pool ${p}"))
      .appendedAll(
        Option.when(q.runningStages + q.queuedStages > 0)(
          s"stages ${of(q.runningStages, q.maxRunning)} running, ${q.queuedStages} queued"
        )
      )
      .appendedAll(Option.when(q.isChanged)("changed"))
      .appendedAll(q.waitingReason.map(r => s"waiting: ${r}"))
      .mkString("\t")

end WvletQueueCommand
