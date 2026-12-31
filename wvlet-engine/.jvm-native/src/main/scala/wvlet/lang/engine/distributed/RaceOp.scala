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
package wvlet.lang.engine.distributed

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.engine.SpooledResult
import wvlet.lang.engine.catalog.TableFolderMissing
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.vector.*
import wvlet.uni.log.LogSupport

import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.atomic.AtomicReference

/**
  * A query run on the local engine (`local`) and on a cluster (`remote`) at once
  * (`distributed_race_local`, `design/distributed.md` Mode selection). The local side runs on the
  * calling thread as a nested query, the cluster side on a thread of its own. The first to finish
  * wins:
  *
  *   - when the local side wins, the cluster query is cancelled ([[ClusterCancel]]): its workers
  *     stop its tasks and drop its buffers and spools;
  *   - when the cluster wins, the local side's query is cancelled, so its pool tasks stop, and its
  *     operators close (releasing their memory and spill files) before its rows are returned.
  *
  * A side that fails leaves the other to finish; the query fails only when both do. Cancelling the
  * enclosing query cancels both. Both sides read the whole result before the first batch returns
  *
  * @param newThread
  *   makes the cluster side's thread
  */
class RaceOp(
    local: Operator,
    val remote: ClusterOp,
    newThread: Runnable => Thread = Thread(_, "wvlet-race-cluster")
) extends WritingOperator
    with LogSupport:
  def schema: Schema = local.schema

  override def name: String = "Race"

  override def writePlacement: Option[String] = remote.writePlacement

  // Only one side can commit files, so a write has no race
  def writeRows(sink: WriteSink, commit: WriteCommit): Unit = remote.writeRows(sink, commit)

  override protected def extraInputs(indent: Int): Seq[String] = Seq(
    local.explain(indent),
    remote.explain(indent)
  )

  private val won                   = AtomicReference[ExecutionMode](null)
  private var rows: Iterator[Batch] = null
  private var started               = false
  // The cluster's result, if it won
  private var result: SpooledResult = null

  /** The side whose rows were returned (Local or Distributed), or null before the race ends */
  def winner: ExecutionMode = won.get()

  protected def nextBatch(): Batch =
    if rows == null then
      started = true
      rows = race()
    if rows.hasNext then
      rows.next()
    else
      null

  private def race(): Iterator[Batch] =
    remote.progress.meterInput()
    val cancel         = ClusterCancel(remote.progress)
    val cluster        = CompletableFuture[SpooledResult]()
    val stopEnclosing  = Option(QueryToken.current).map(_.onCancel(() => cancel.cancel()))
    var thread: Thread = null
    try
      val localRows =
        try
          Some(
            QueryToken.asQuery { token =>
              try
                thread = newThread(() => runCluster(cancel, cluster, token))
                thread.setDaemon(true)
                thread.start()
              catch
                case e: Throwable =>
                  debug(s"The cluster side of a race didn't start: ${e}")
                  cluster.completeExceptionally(e)
              try
                val r = local.drain()
                if won.compareAndSet(null, ExecutionMode.Local) then
                  cancel.cancel()
                r
              finally
                // Waits for the local side's pool tasks, which its cancellation stops
                QueryToken.closing(token)(local.close())
            }
          )
        catch
          case e: Throwable if won.get() == ExecutionMode.Distributed =>
            // The cluster won and stopped the local side: its cancellation isn't the enclosing
            // query's
            TaskRunner.takeInterrupt()
            None
          case e: Throwable =>
            debug(s"The local side of a race failed: ${e}")
            // Not stopped by the cluster: a limit of the query, an interrupt, or the enclosing query's cancellation,
            // which stops the cluster side too
            if isCancellation(e) || Option(QueryToken.current).exists(_.isCancelled) then
              cancel.cancel()
              throw e
            // The cluster's rows, or the local side's failure if both failed
            try
              result = clusterRows(cluster, cancel)
              won.compareAndSet(null, ExecutionMode.Distributed)
              remote.progress.used.meter.check()
              return result.batches
            catch
              case c: Throwable =>
                e.addSuppressed(c)
                throw e
      localRows match
        case Some(r) if won.get() == ExecutionMode.Local =>
          r.iterator
        case _ =>
          result = clusterRows(cluster, cancel)
          remote.progress.used.meter.check()
          result.batches
    finally
      stopEnclosing.foreach(_.close())
      // The cancelled cluster query ends (and tells its workers to drop it) before returning
      if thread != null then
        joinUninterruptibly(thread)
      remote.progress.countUsed(cluster.isDone && !cluster.isCompletedExceptionally)
      // The cluster finished too, but its rows aren't used
      if result == null && cluster.isDone && !cluster.isCompletedExceptionally then
        cluster.join().close()
    end try

  end race

  private def runCluster(
      cancel: ClusterCancel,
      result: CompletableFuture[SpooledResult],
      local: QueryToken
  ): Unit =
    try
      result.complete(remote.cluster.run(remote.plan, cancel))
      if won.compareAndSet(null, ExecutionMode.Distributed) then
        local.cancel()
    catch
      case e: Throwable =>
        result.completeExceptionally(e)
        e match
          case m: TableFolderMissing =>
            // So that later queries on the table don't race
            remote.parts.foreach(_.remember(m))
          case _ =>

  private def isCancellation(e: Throwable): Boolean =
    e match
      case _: InterruptedException =>
        true
      case w: WvletLangException =>
        w.statusCode == StatusCode.QUERY_CANCELLED ||
        QueryOutcome.isInputLimit(w.statusCode, Option(w.getMessage))
      case _ =>
        false

  /** The cluster side's rows; an interrupt while waiting cancels the cluster query */
  private def clusterRows(
      f: CompletableFuture[SpooledResult],
      cancel: ClusterCancel
  ): SpooledResult =
    try
      f.get()
    catch
      case e: ExecutionException =>
        throw e.getCause
      case _: InterruptedException =>
        cancel.cancel()
        TaskRunner.restoreInterrupt()
        throw StatusCode.QUERY_CANCELLED.newException("The query was cancelled")

  private def joinUninterruptibly(t: Thread): Unit =
    var interrupted = false
    while t.isAlive do
      try
        t.join()
      catch
        case _: InterruptedException =>
          interrupted = true
    if interrupted then
      TaskRunner.restoreInterrupt()

  override def close(): Unit =
    rows = Iterator.empty
    if result != null then
      result.close()
    // Never started: release the local side's operators (a race closes them itself)
    if !started then
      local.close()

end RaceOp
