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

import wvlet.uni.log.LogSupport

/**
  * How long a store keeps the checkpoints and runs it published for client replicas.
  *
  * @param keepCheckpoints
  *   the newest checkpoints always kept
  * @param leaseMillis
  *   how long a replica's lease on a checkpoint lasts after its last tail request
  * @param graceMillis
  *   how long a superseded checkpoint is kept for readers without a lease
  * @param collect
  *   whether the store deletes old checkpoints and runs at all
  */
case class CheckpointRetention(
    keepCheckpoints: Int = 2,
    leaseMillis: Long = 30000,
    graceMillis: Long = 600000,
    collect: Boolean = true
):
  require(keepCheckpoints >= 1, s"keepCheckpoints must be at least 1: ${keepCheckpoints}")

  def withKeepCheckpoints(n: Int): CheckpointRetention = copy(keepCheckpoints = n)
  def withLeaseMillis(ms: Long): CheckpointRetention   = copy(leaseMillis = ms)
  def withGraceMillis(ms: Long): CheckpointRetention   = copy(graceMillis = ms)
  def noCollection(): CheckpointRetention              = copy(collect = false)

/**
  * The store's leases: for each client replica, the oldest checkpoint it may read and when the
  * store last heard from it. Collection keeps every checkpoint at or above a live lease
  * (`Checkpoints.lean`, `reads_published`). The table lives in memory, so a restarted store
  * collects nothing until one lease period passed and the replicas that still read reported again
  * ([[ready]]).
  *
  * Collection fixes its floor under the table's lock ([[fixFloor]]), and later renewals below that
  * floor are refused, so a collection and a lease never interleave: the model's `collect` is one
  * step.
  */
class CheckpointLeases(val leaseMillis: Long, now: () => Long = () => System.currentTimeMillis()):
  private val startedAt = now()
  private val leases    = scala.collection.mutable.Map.empty[String, (Long, Long)]
  // The floor of the latest collection; checkpoints below it may be deleted already
  private var collectFloor = 0L

  /**
    * Records that `replica` may read checkpoints at or above `version`. Returns false, recording
    * nothing, when a collection may delete that checkpoint already.
    */
  def renew(replica: String, version: Long): Boolean = synchronized {
    if version < collectFloor then
      false
    else
      leases(replica) = (version, now())
      true
  }

  /** Drops `replica`'s lease */
  def expire(replica: String): Unit = synchronized {
    leases.remove(replica)
  }

  /** The version `replica`'s live lease names */
  def get(replica: String): Option[Long] = synchronized {
    dropExpired()
    leases.get(replica).map(_._1)
  }

  /** The oldest version a live lease names */
  def floor: Option[Long] = synchronized {
    dropExpired()
    leases.values.map(_._1).minOption
  }

  /**
    * Fixes a collection's floor: at or below `bound` and every live lease. Renewals below it are
    * refused from now on.
    */
  def fixFloor(bound: Long): Long = synchronized {
    dropExpired()
    val f = leases.values.map(_._1).foldLeft(bound)(_ min _)
    collectFloor = collectFloor.max(f)
    f
  }

  /** Whether a lease period passed since the table started, so every reading replica is in it */
  def ready: Boolean = now() - startedAt >= leaseMillis

  private def dropExpired(): Unit =
    val t = now()
    leases.filterInPlace((_, l) => t - l._2 < leaseMillis)

end CheckpointLeases

/**
  * Deletes the checkpoints and runs no reader needs: it keeps the newest `keepCheckpoints`, every
  * checkpoint superseded less than `graceMillis` ago, and every one at or above a live lease, then
  * every run a kept checkpoint names. Called by one thread, the store's publishing thread, after
  * each publish.
  */
class CheckpointCollector(
    checkpoints: CheckpointStore,
    retention: CheckpointRetention,
    val leases: CheckpointLeases,
    now: () => Long = () => System.currentTimeMillis()
) extends LogSupport:
  // When this collector first saw each checkpoint superseded by a newer one
  private val supersededAt = scala.collection.mutable.Map.empty[Long, Long]
  private var swept        = false

  /**
    * Deletes what no reader needs; does nothing until the leases are [[CheckpointLeases.ready]].
    * `openSince` is the version that the oldest open transaction reads
    */
  def collect(openSince: Long = Long.MaxValue): CollectedObjects =
    if !retention.collect || !leases.ready then
      return CollectedObjects(Nil, Nil)
    val vs = checkpoints.versions
    if vs.isEmpty then
      return CollectedObjects(Nil, Nil)
    val t = now()
    vs.dropRight(1).foreach(v => supersededAt.getOrElseUpdate(v, t))
    val live = vs.toSet
    supersededAt.filterInPlace((v, _) => live.contains(v))
    val bound = vs.find(v => supersededAt.get(v).forall(t - _ < retention.graceMillis))
    val floor = leases.fixFloor(
      CheckpointCollector.floor(
        CheckpointCollector.newestKept(vs, retention.keepCheckpoints),
        bound.getOrElse(vs.last),
        None
      )
    )
    // Runs left by a publish that failed or by an earlier process are swept once
    if vs.head < floor || !swept then
      swept = true
      val c = checkpoints.collect(floor, openSince)
      if c.checkpoints.nonEmpty || c.runs.nonEmpty then
        debug(s"Collected ${c.checkpoints.size} checkpoints and ${c.runs.size} runs below ${floor}")
      c
    else
      CollectedObjects(Nil, Nil)

end CheckpointCollector

object CheckpointCollector:
  /** The version of the `keep`-th newest of `versions` (oldest first), or 0 with fewer */
  def newestKept(versions: IndexedSeq[Long], keep: Int): Long = versions
    .reverse
    .drop((keep - 1).max(0))
    .headOption
    .getOrElse(0L)

  /** The oldest version kept: at or below the newest kept, the grace bound, and every lease */
  def floor(newestKept: Long, bound: Long, leaseFloor: Option[Long]): Long =
    leaseFloor.foldLeft(newestKept.min(bound))(_ min _)
