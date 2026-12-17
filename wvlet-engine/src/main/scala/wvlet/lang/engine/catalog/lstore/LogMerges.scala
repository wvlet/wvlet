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

/** The merge base of two versions ([[LogMerges.baseOf]]) */
enum MergeBase:
  /** Version `seq` of the log of branch `branch` (its id), an ancestor of both heads */
  case At(branch: String, seq: Long)

  /** The heads share only the empty version 0 */
  case Empty

  /** The base may be one of `candidates`, but a dropped branch's log held what would tell */
  case Unknown(candidates: Seq[(String, Long)])

  /** Several common ancestors, and none that every other one is an ancestor of: criss-cross */
  case CrissCross(candidates: Seq[(String, Long)])

/**
  * The history of merges between branches (`WvletFormal/LogCatalog/MergeBase.lean`). Each branch's
  * log is linear, so the ancestors of a version are, per branch log, every seq up to some seq: its
  * clock. A branch is named by its id, empty for `main`, so a re-created branch is another one
  */
object LogMerges:
  /** For each branch log, the newest seq of it among a version's ancestors */
  type Clock = Map[String, Long]

  /** Which commits change a workspace's entries on `main`: `direct` (the default) or `merges` */
  val MainCommitsProperty = "workspace.main_commits"
  val DirectCommits       = "direct"
  val MergesOnly          = "merges"

  def mainTakesMergesOnly(properties: Map[String, String]): Boolean = properties
    .get(MainCommitsProperty)
    .contains(MergesOnly)

  /** Why `properties` can't be set: an unknown `workspace.main_commits` would mean `direct` */
  def checkProperties(properties: Map[String, String]): Option[String] = properties
    .get(MainCommitsProperty)
    .filterNot(Set(DirectCommits, MergesOnly))
    .map(v => s"invalid ${MainCommitsProperty} '${v}': use ${DirectCommits} or ${MergesOnly}")

  private def join(a: Clock, b: Iterable[(String, Long)]): Clock =
    b.foldLeft(a) { case (acc, (k, s)) =>
      acc.updated(k, acc.getOrElse(k, 0L).max(s))
    }

  /** The clock of version `seq` of branch `c`: its own lineage, joined with its merges */
  def clock(c: LogCatalog, seq: Long): Clock =
    val own =
      c.lineage
        .collect {
          case r if r.from < r.to.min(seq) =>
            r.branchId -> r.to.min(seq)
        }
        .toMap
    join(own, c.at(seq).merges.flatMap(_._2.ancestors).to(Iterable))

  /** The branch log that holds version `seq` of `c`, by id: `c`'s own, or a parent's */
  def ownerOf(c: LogCatalog, seq: Long): String =
    c.lineage.find(_.from < seq).getOrElse(c.lineage.last).branchId

  /** The newest common ancestor on each branch log (`MergeBase.cands`), by branch id */
  def candidates(a: Clock, b: Clock): Seq[(String, Long)] = a
    .toSeq
    .flatMap((id, s) => b.get(id).map(t => id -> s.min(t)))
    .filter(_._2 >= 1)
    .sortBy(_._1)

  /**
    * The merge base of two versions: the common ancestor that every other one is an ancestor of
    * (`MergeBase.base_lowest`). `clockOf` gives the clock of a version of a branch log, None for a
    * dropped branch's
    */
  def baseOf(a: Clock, b: Clock, clockOf: (String, Long) => Option[Clock]): MergeBase =
    val cs     = candidates(a, b)
    val clocks = cs.map((id, s) => (id, s) -> clockOf(id, s))
    clocks
      .collectFirst {
        case (c, Some(k)) if cs.forall((id, s) => s <= k.getOrElse(id, 0L)) =>
          MergeBase.At(c._1, c._2)
      }
      .getOrElse(
        if cs.isEmpty then
          MergeBase.Empty
        else if cs.size == 1 then
          // Nothing else to cover, whether or not its log is left
          MergeBase.At(cs.head._1, cs.head._2)
        else if clocks.exists(_._2.isEmpty) then
          MergeBase.Unknown(cs)
        else
          MergeBase.CrissCross(cs)
      )

  /** [[baseOf]] for versions of two live branches, among the live `branches` */
  def baseOf(a: (LogCatalog, Long), b: (LogCatalog, Long), branches: Seq[LogCatalog]): MergeBase =
    val byId = branches.map(c => c.branchId -> c).toMap
    baseOf(clock(a._1, a._2), clock(b._1, b._2), (id, s) => byId.get(id).map(clock(_, s)))

  /** The `MergeFrom` of a merge of `source` into `target`, each a branch at a version */
  def mergeFrom(
      source: (LogCatalog, Long),
      target: (LogCatalog, Long),
      base: Option[(String, Long)],
      relations: Seq[MergedRelation] = Nil
  ): CatalogOp.MergeFrom =
    val (from, seq) = source
    val mine        = clock(target._1, target._2)
    val theirs      = clock(from, seq)
    CatalogOp.MergeFrom(
      from.branch,
      ownerOf(from, seq),
      seq,
      base,
      relations,
      theirs.toSeq.filter((id, s) => s > mine.getOrElse(id, 0L)).sortBy(_._1),
      target._2
    )

  /**
    * The oldest version of each branch's log that another branch's clock names, by branch id, of
    * `branches`, each at its head (`MergeBase.pins`)
    */
  private[catalog] def oldestNamed(branches: Seq[(LogCatalog, Long)]): Map[String, Long] =
    val clocks = branches.map((b, h) => b.branchId -> clock(b, h))
    branches
      .flatMap { (b, _) =>
        clocks
          .filter(_._1 != b.branchId)
          .flatMap(_._2.get(b.branchId))
          .minOption
          .map(b.branchId -> _)
      }
      .toMap

  /**
    * What an expiry pass over `branches`, each at its head, keeps for merge bases: for each branch
    * log, by id, the oldest version another live branch's clock names pins the floors of its
    * workspaces (`MergeBase.pins_keep`). Tables have no merges, so they expire as before
    */
  private[lstore] def pins(
      branches: Seq[(LogCatalog, Long)],
      now: Long
  ): Map[String, Seq[SubscriptionRecord]] =
    val withWorkspaces = branches.filter((b, _) => b.relations.workspaces.entries.nonEmpty)
    if withWorkspaces.isEmpty || branches.size < 2 then
      Map.empty
    else
      val named = oldestNamed(branches)
      withWorkspaces
        .flatMap { (b, _) =>
          named
            .get(b.branchId)
            .flatMap { oldest =>
              val ids =
                b.relations
                  .workspaces
                  .entries
                  .collect {
                    case (id, vs) if vs.exists(v => v.isOpen || v.removedSeq > oldest) =>
                      id
                  }
                  .toSeq
                  .sorted
              Option.when(ids.nonEmpty)(
                b.branchId ->
                  Seq(SubscriptionRecord("merge_base", b.branch, ids, oldest, Long.MaxValue, now))
              )
            }
        }
        .toMap

  end pins

end LogMerges
