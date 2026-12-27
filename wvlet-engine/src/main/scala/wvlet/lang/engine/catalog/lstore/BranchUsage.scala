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

import wvlet.lang.lstore.LogBranches
import wvlet.uni.util.ULID

/**
  * What a branch costs in storage, as `system.branches` shows it: when it was last written (its
  * latest own commit, or its creation when it has none), and the data files only it holds
  */
case class BranchUsage(lastCommitMillis: Option[Long], ownFiles: Int, ownBytes: Long)

object BranchUsage:

  /**
    * The usage of every branch of the database of `c`, by name. A branch's own files are those its
    * retained versions and snapshots read, by the floors expiry would set at `now`, and no other
    * branch's do: what dropping it frees through expiry and garbage collection. Nothing is written
    */
  def of(c: LogCatalog, now: Long = System.currentTimeMillis()): Map[String, BranchUsage] =
    val record   = c.retention
    val branches = CatalogExpiry.branchesOf(c).map(b => b -> b.head)
    val floors   = CatalogExpiry.floorsOf(
      branches,
      record.policy,
      record,
      now,
      CatalogExpiry.pinsOf(LogSubscriptions.byBranch(c.database), now)
    )
    val sets  = PassPartitionSets(c.relations.setSource)
    val bytes =
      branches
        .flatMap((b, h) => CatalogExpiry.referenced(b, h, sets).values.filterNot(_.isSet))
        .map(r => r.path -> r.bytes)
        .toMap
    val keeps = branches.map((b, h) =>
      (b, h, CatalogExpiry.kept(b, floors(b.branchId), h, Some(sets.leavingOut(ExpiredSets(b)))))
    )
    val holders = keeps.iterator.flatMap(_._3).toSeq.groupMapReduce(identity)(_ => 1)(_ + _)
    val forks   = c.onBranch(LogBranches.Main).branches.map(b => b.name -> b).toMap
    keeps
      .map { (b, h, keep) =>
        val own = keep.toSeq.filter(holders(_) == 1).flatMap(bytes.get)
        b.branch -> BranchUsage(lastCommit(b, h, forks.get(b.branch)), own.size, own.sum)
      }
      .toMap

  end of

  // The time of the branch's latest own commit, else of its creation (none for an empty main)
  private def lastCommit(
      b: LogCatalog,
      head: Long,
      fork: Option[wvlet.lang.lstore.LogBranch]
  ): Option[Long] =
    if fork.exists(_.forkSeq >= head) then
      fork.map(f => ULID(f.id).epochMillis)
    else
      CatalogView(b.relations, head).commitsAt(head).map(_.timeMillis).maxOption

end BranchUsage
