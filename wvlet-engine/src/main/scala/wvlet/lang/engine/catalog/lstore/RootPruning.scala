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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.lstore.RowVersion

/**
  * What a full root keeps under the log's horizon (`WvletFormal/LogCatalog/FullRoots.lean`, `keep`,
  * and `Horizon.lean`). A read may start at a version at or above the horizon, or at a pinned one:
  * a snapshot's version, or the fork of a clone some kept version of its table names (a clone reads
  * its parent as of its fork). A row version no such read sees is pruned.
  */
case class RootPruning(horizon: Long, pins: Set[Long]):
  /** Whether a read at `seq` may start */
  def retained(seq: Long): Boolean = seq >= horizon || pins.contains(seq)

  /** Whether a retained read sees `v`, a version as of the root's seq */
  def keep(v: RowVersion[?]): Boolean =
    v.isOpen || v.removedSeq > horizon || pins.exists(v.visibleAt)

  /** Whether the root keeps the commit of version `seq` */
  def keepCommit(seq: Long): Boolean = retained(seq)

object RootPruning:
  /** Keeps everything: no horizon */
  val none: RootPruning = RootPruning(0L, Set.empty)

  /** The pruning of a root of `relations` at `seq` (applied) */
  def of(relations: CatalogRelations, seq: Long): RootPruning =
    val view = CatalogView(relations, seq)
    val h    = view.horizon
    if h <= 0 then
      none
    else
      // A clone of a clone reads its parent as of its fork too: repeat until no fork is new
      var pins  = view.snapshots.map(_._2.seq).toSet
      var grown = true
      while grown do
        val p     = RootPruning(h, pins)
        val forks =
          relations
            .tables
            .entries
            .flatMap((_, vs) =>
              vs.filter(v => v.addedSeq <= seq && p.keep(asOf(v, seq))).flatMap(_.row.forkSeq)
            )
            .toSet
        grown = !forks.subsetOf(pins)
        pins ++= forks
      RootPruning(h, pins)

  /** `v` as a read at or before `seq` sees it: a removal after `seq` is undone */
  def asOf[R](v: RowVersion[R], seq: Long): RowVersion[R] =
    if v.removedSeq > seq then
      v.copy(removedSeq = Long.MaxValue)
    else
      v

end RootPruning
