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
package wvlet.lang.oltp

import wvlet.lang.api.StatusCode
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.util.ULID

/**
  * The checkpoints of a store whose writers replace each other, with the steps of
  * `SharedCheckpoints.lean`. The writer's claims name the checkpoints that are kept, so only the
  * newest writer changes them, and the next one opens from the last of them.
  *
  * The name of each object starts with the epoch that made it. A replaced writer may go on for a
  * while. It deletes only objects of its own epoch and of older ones that its last claim doesn't
  * need, so it deletes nothing that a later writer uses.
  *
  * One thread publishes and collects, the store's publishing thread.
  */
class ClaimedCheckpoints(store: ObjectStore, root: ObjectUri, claims: OwnClaims)
    extends CheckpointStore(store, root):
  import ClaimedCheckpoints.*

  private def names: IndexedSeq[String] = claims.last.checkpoints

  // The runs of the kept checkpoints by checkpoint, for the publishing thread. They never change.
  // Not for `readOption`, by which a replica finds out whether a checkpoint is still there
  private var runsOfKept = Map.empty[String, IndexedSeq[RunRef]]

  private def keptRuns(): IndexedSeq[RunRef] =
    runsOfKept = names.map(n => n -> runsOfKept.getOrElse(n, readNamed(n).runs.toIndexedSeq)).toMap
    names.reverse.flatMap(runsOfKept)

  private def own(name: String): String = f"${claims.epoch}%020d-${name}"

  override protected def newRunName(): String = own(super.newRunName())

  override protected def txnFileName(f: RunFile): String = own(f.name)

  // A file has the name of its object once it was copied from there
  override protected def isFile(name: String, f: RunFile): Boolean =
    name == f.name || fileNameOf(name) == f.name

  /**
    * Uploads a run's file, unless a kept checkpoint has it, which an older writer may have uploaded
    */
  override def publishFile(f: RunFile): RunRef = keptRuns()
    .find(r => isFile(r.name, f))
    .orElse(uploadedByTxn(f))
    .getOrElse {
      val name = own(f.name)
      if store.head(runUri(name)).isEmpty then
        store.putIfAbsent(runUri(name), f.readAll())
      RunRef(name, f.bytes, f.maxVersion, f.firstKey, f.lastKey)
    }

  /** Uploads `c` and names it in the writer's next claim. Fails once another writer took over */
  override def publish(c: Checkpoint): Boolean =
    // A new name for each try, since the runs of an earlier one may be deleted
    val name = own(f"${c.version}%020d-${ULID.newULIDString}")
    if store.putIfAbsent(checkpointUri(name), CheckpointStore.encode(c)).isEmpty then
      throw StatusCode.UNEXPECTED_STATE.newException(s"Checkpoint ${name} already exists")
    take(cs => cs :+ name)
    true

  override def latest: Option[Checkpoint] = names.lastOption.map(readNamed)

  override def versions: IndexedSeq[Long] = names.map(versionOf).distinct

  override def read(v: Long): Checkpoint = readOption(v).getOrElse(
    throw StatusCode.VERSION_EXPIRED.newException(s"The store keeps no checkpoint at version ${v}")
  )

  override def readOption(v: Long): Option[Checkpoint] = names
    .reverseIterator
    .find(versionOf(_) == v)
    .map(readNamed)

  /**
    * Stops naming the checkpoints below `floor` but the newest, and then deletes what the claim
    * doesn't need, the archived log before the oldest one included. Fails, deleting nothing, once
    * another writer took over
    */
  override def collect(floor: Long, openSince: Long): CollectedObjects =
    val before = versions
    // Also finds out whether an earlier claim was made, whose checkpoint may need these runs
    take(cs => cs.dropRight(1).filter(versionOf(_) >= floor) ++ cs.lastOption)
    val kept = names
    // All of them must be readable, or a run that one needs would be deleted
    val runs = keptRuns().map(_.name).toSet
    store
      .list(root.resolve("checkpoints/"))
      .map(_.uri.key.split('/').last)
      .filter(n => mayDelete(n) && !kept.contains(n))
      .foreach(n => store.delete(checkpointUri(n)))
    val dropped = unusedRuns(runs, versions.lastOption.getOrElse(0L)).filter(mayDelete)
    dropped.foreach(n => store.delete(runUri(n)))
    // The log goes on from the oldest kept checkpoint
    kept.headOption.foreach(c => claims.deleteOld(versionOf(c).min(openSince)))
    CollectedObjects(before.diff(versions), dropped)

  private def mayDelete(name: String): Boolean = epochOf(name).exists(_ <= claims.epoch)

  private def readNamed(name: String): Checkpoint = CheckpointStore.decode(
    name,
    store.get(checkpointUri(name))
  )

  private def take(change: IndexedSeq[String] => IndexedSeq[String]): Unit =
    if !claims.take(c => c.withCheckpoints(change(c.checkpoints))) then
      throw StatusCode
        .LOG_FENCED
        .newException(s"Another writer took over from epoch ${claims.epoch}, with its checkpoints")

end ClaimedCheckpoints

object ClaimedCheckpoints:
  // <epoch>-<version>-<id> for a checkpoint, and <epoch>-<file> for a run
  private def epochOf(name: String): Option[Long] = name.takeWhile(_ != '-').toLongOption

  private def versionOf(checkpoint: String): Long = checkpoint.split('-')(1).toLong

  /** The name of the file that the run was uploaded from */
  private[oltp] def fileNameOf(run: String): String = run.drop(run.indexOf('-') + 1)
