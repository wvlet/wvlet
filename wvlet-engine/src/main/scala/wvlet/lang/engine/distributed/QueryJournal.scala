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

import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException

/**
  * What a `durable` query keeps in the object store under `<root>/<query>/`, so a coordinator that
  * restarts resumes it (`design/distributed.md`, Coordinator recovery). Every record is written
  * once with `putIfAbsent`; the model is `formal/WvletFormal/Exchange/Recovery.lean`.
  *
  *   - `_epochs/<n>`: each coordinator that runs the query claims the next epoch, and numbers its
  *     attempts within it ([[attempt]]), so it never reuses the prefix of an attempt an earlier
  *     coordinator started: a worker may still be writing there.
  *   - `_journal/<name>`: the plan and each re-planning decision. A restarted coordinator reads a
  *     recorded decision instead of deciding again.
  *   - `_alive`: rewritten while a coordinator runs the query ([[markAlive]]).
  *   - `<stage>/<task>/_commit` and `<stage>/<task>/<attempt>/`: commit markers and attempt output.
  */
final class QueryJournal(store: ObjectStore, root: ObjectUri, val query: String):
  ExchangePaths.requireSegment(query, "A query id for journal paths")

  private val queryRoot: ObjectUri           = ExchangePaths.under(root, s"${query}/")
  private def under(path: String): ObjectUri = ExchangePaths.under(queryRoot, path)

  /** The commit markers of the query's tasks */
  val markers: ObjectStoreCommitMarkers = ObjectStoreCommitMarkers(store, root)

  /** The epochs claimed so far */
  def epochs: Int = claimedEpochs.size

  private def claimedEpochs: Seq[Int] = store
    .list(under("_epochs/"), recursive = true)
    .filterNot(_.isDirectory)
    .flatMap(o => o.uri.key.split('/').lastOption.flatMap(_.toIntOption))

  /** Claim the next epoch for a coordinator starting to run the query */
  def claimEpoch(): Int =
    var n             = claimedEpochs.maxOption.map(_ + 1).getOrElse(0)
    def check(): Unit = require(n <= QueryJournal.MaxEpoch, s"Query ${query} claimed ${n} epochs")
    check()
    while store.putIfAbsent(under(s"_epochs/${n}"), Array.emptyByteArray).isEmpty do
      n += 1
      check()
    n

  /** The attempt number of the `n`-th attempt a coordinator of `epoch` starts for a task */
  def attempt(epoch: Int, n: Int): Int =
    require(n < QueryJournal.AttemptsPerEpoch, s"Attempt ${n} of a task in one epoch")
    epoch * QueryJournal.AttemptsPerEpoch + n

  /**
    * Record `bytes` under `name` unless a record is there; the record it holds afterwards. A
    * restarted coordinator gets the first coordinator's record back
    */
  def record(name: String, bytes: Array[Byte]): Array[Byte] =
    val uri = recordUri(name)
    if store.putIfAbsent(uri, bytes).isDefined then
      bytes
    else
      store.get(uri)

  /** The record under `name`, if one was written */
  def recorded(name: String): Option[Array[Byte]] =
    try
      Some(store.get(recordUri(name)))
    catch
      case e: StorageException if e.isNotFound =>
        None

  private def recordUri(name: String): ObjectUri =
    name.split('/').foreach(ExchangePaths.requireSegment(_, s"A journal record name ${name}"))
    under(s"_journal/${name}")

  /**
    * Delete the output of abandoned attempts: those of a task whose marker names another attempt,
    * or says *superseded*. Attempts of a task that hasn't committed stay, as any of them may still
    * commit, even one an earlier coordinator started. Returns the objects deleted
    */
  def sweep(): Int =
    val byTask = objects().flatMap { o =>
      o.uri.key.substring(queryRoot.key.length).split('/') match
        case Array(stage, task, attempt, _*)
            if stage.toIntOption.isDefined && task.toIntOption.isDefined &&
              attempt.toIntOption.isDefined =>
          Some((ProducerTask(query, stage.toInt, task.toInt), attempt.toInt, o.uri))
        case _ =>
          None
    }
    var deleted = 0
    byTask
      .groupBy(_._1)
      .foreach { (task, outputs) =>
        val abandoned: Int => Boolean =
          markers.committed(task) match
            case Some(CommitRecord.Committed(winner)) =>
              _ != winner
            case Some(CommitRecord.Superseded) =>
              _ => true
            case None =>
              _ => false
        outputs
          .filter((_, a, _) => abandoned(a))
          .foreach { (_, _, uri) =>
            store.delete(uri)
            deleted += 1
          }
      }
    deleted

  end sweep

  /** Everything the query wrote */
  def objects(): Seq[ObjectInfo] = store.list(queryRoot, recursive = true).filterNot(_.isDirectory)

  /** Delete everything the query wrote, once it ended. Returns the objects deleted */
  def purge(): Int =
    val all = objects()
    all.foreach(o => store.delete(o.uri))
    all.size

  /** Say that a coordinator still runs the query, so that no [[ExchangeCleaner]] deletes it */
  def markAlive(): Unit = store.put(under("_alive"), Array.emptyByteArray)

end QueryJournal

object QueryJournal:
  /** Attempts a coordinator may start per task in one epoch */
  final val AttemptsPerEpoch: Int = 1 << 16

  /** The last epoch whose attempt numbers fit in an Int */
  final val MaxEpoch: Int = Int.MaxValue / AttemptsPerEpoch - 1
