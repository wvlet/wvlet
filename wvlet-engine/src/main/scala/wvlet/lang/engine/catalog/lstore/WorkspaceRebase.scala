package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.LogBranches
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import scala.util.Try
import scala.util.control.NonFatal

/**
  * Rebases of workspace branches: the changesets of a branch since its merge base with another
  * branch, cherry-picked one version at a time onto a new branch forked from the other's head. Each
  * replayed version commits as transaction `rebase-<source branch id>-<version>`, so running the
  * rebase again skips the versions that landed, and continues after a staged conflict
  */
object WorkspaceRebase extends LogSupport:
  import WorkspaceMerge.*

  /** What a rebase led to */
  enum Outcome:
    /** Branch `branch` holds the rebased changesets; `replayed` of them committed by this run */
    case Rebased(branch: String, replayed: Int)

    /**
      * Replaying version `version` of the source staged conflicts on branch `branch`: settle them,
      * then run the rebase again to go on
      */
    case Conflicts(branch: String, version: Long, conflicts: StagedMerges.Outcome.Conflicts)

  private def failed(message: String): WvletLangException = StatusCode
    .INVALID_ARGUMENT
    .newException(message)

  /**
    * What one commit of a rebase replays: version `seq` of the source, or its transaction `ordinal`
    * when another one of that version is left out
    */
  private[lstore] case class Step(seq: Long, ordinal: Option[Int] = None):
    def pickFrom(source: LogCatalog): Pick = Pick(PickOp.CherryPick, source, seq, ordinal)

    def txId(source: LogCatalog): String =
      s"rebase-${source.branchId}-${seq}${ordinal.fold("")(o => s".${o}")}"

  /**
    * What a rebase of `source` onto `onto` replays, oldest first: the versions of its own log after
    * its merge base with `onto`, without merges of versions `onto` has
    */
  private[lstore] def stepsOf(source: LogCatalog, onto: LogCatalog): Seq[Step] =
    def cannot(r: String) = failed(
      s"Can't rebase branch ${source.branch} onto ${onto.branch}: ${r}"
    )
    val branches = CatalogExpiry.branchesOf(source, source.branches)
    val covered  = LogMerges.clock(onto, onto.head)
    val forkSeq  = source.branchInfo.fold(0L)(_.forkSeq)
    // The versions before the fork are the parent's, which `onto` must have
    val forkKnown = source.branchInfo.forall(b => covered.get(b.parentId).exists(_ >= b.forkSeq))
    val from      =
      LogMerges.baseOf(source -> source.head, onto -> onto.head, branches) match
        case MergeBase.At(id, seq) if id == source.branchId =>
          seq
        case MergeBase.At(_, _) if forkKnown =>
          forkSeq
        case MergeBase.At(_, _) =>
          throw cannot(
            s"${onto.branch} doesn't have the version ${source.branch} started from: rebase or " +
              "merge the branch it started from first"
          )
        case MergeBase.CrissCross(_) =>
          throw cannot("they were merged into each other crosswise; merge them instead")
        case _ =>
          throw cannot("their merge base can't be read; merge them instead")
    val start = from.max(forkSeq)
    stepsAfter(source, start, covered)

  end stepsOf

  // The versions of `source` after `from`, without merges of the versions in the clock `covered`,
  // whose changes are there already, and what expiry wrote. A version may hold the transactions of
  // several sessions, whose others are replayed
  private def stepsAfter(source: LogCatalog, from: Long, covered: Map[String, Long]): Seq[Step] =
    (from + 1 to source.head).flatMap { seq =>
      val txs = LogChangesets.read(source, seq - 1, seq)
      val own = txs.filterNot(t =>
        t.merge.exists(m => covered.get(m.branch).exists(_ >= m.seq)) || (
          t.operations.nonEmpty &&
            t.operations
              .forall {
                case _: CatalogOp.SetHorizon =>
                  true
                case _ =>
                  false
              }
        )
      )
      if own.size == txs.size then
        Seq(Step(seq))
      else
        own.map(t => Step(seq, Some(t.ordinal)))
    }

  /**
    * Rebases branch `source` onto branch `onto` (of the same database as `c`) as branch `as`: one
    * commit per replayed version, with its messages. Running it again after a conflict continues.
    * Without `as`, it replays into a branch of its own and, when nothing conflicted, makes `source`
    * a new branch of the same name holding the result; refused while another branch starts from
    * `source`
    */
  def rebase(
      c: LogCatalog,
      source: String,
      onto: String,
      as: Option[String],
      author: String = "wvlet"
  ): Outcome =
    if source == LogBranches.Main then
      throw failed("Branch main can't be rebased: rebase a branch onto it")
    if source == onto then
      throw failed(s"Can't rebase branch ${source} onto itself")
    val b = c.onBranch(source)
    val o = c.onBranch(onto)
    // Before the versions are read: an in-place rebase must see each commit after them
    val head  = b.head
    val steps = stepsOf(b, o)
    // Every changeset must be a file change before anything is created
    steps.foreach { s =>
      try
        pickedPaths(s.pickFrom(b))
      catch
        case e: WvletLangException =>
          throw failed(s"Can't rebase branch ${source} onto ${onto}. ${e.getMessage}")
    }
    as match
      case Some(name) =>
        replay(b, steps, target(c, b, o, steps, name), author)
      case None =>
        val children = c.branches.filter(x => x.parent == source && x.parentId == b.branchId)
        if children.nonEmpty then
          throw failed(
            s"Branch ${source} can't be rebased in place: ${children
                .map(_.name)
                .mkString(", ")} start from it. Rebase it as another branch"
          )
        inPlace(c, b, head, o, steps, author)

  end rebase

  // Branch `name`: a new fork of `onto`'s head, or one an earlier run of this rebase made
  private def target(
      c: LogCatalog,
      source: LogCatalog,
      onto: LogCatalog,
      steps: Seq[Step],
      name: String
  ): LogCatalog =
    if name == LogBranches.Main || c.branches.exists(_.name == name) then
      val t     = c.onBranch(name)
      val prior =
        steps.exists(s => t.latest.commit(s.txId(source)).isDefined) ||
          StagedMerges.wasStaged(t, s"rebase-${source.branchId}-") ||
          // A run that stopped before its first commit left a fork of `onto` with nothing on it
          t.branchInfo.exists(i => i.parentId == onto.branchId && t.head == i.forkSeq)
      if !prior then
        throw failed(s"Branch ${name} exists: rebase as a new branch")
      t
    else
      onto.createBranch(name)
      c.onBranch(name)

  private def replay(
      source: LogCatalog,
      steps: Seq[Step],
      target: LogCatalog,
      author: String
  ): Outcome =
    var replayed = 0
    val pending  = steps.iterator.filter(s => target.latest.commit(s.txId(source)).isEmpty)
    var stopped: Option[Outcome] = None
    while stopped.isEmpty && pending.hasNext do
      val s   = pending.next()
      val txs = LogChangesets
        .read(source, s.seq - 1, s.seq)
        .filter(t => s.ordinal.forall(_ == t.ordinal))
      val text = txs.flatMap(_.message).distinct.mkString("\n\n")
      StagedMerges.pick(
        target,
        s.pickFrom(source),
        Option.when(text.nonEmpty)(text),
        author,
        Some(s.txId(source))
      ) match
        case x: StagedMerges.Outcome.Conflicts =>
          stopped = Some(Outcome.Conflicts(target.branch, s.seq, x))
        case StagedMerges.Outcome.Merged(_, _) =>
          replayed += 1
        case StagedMerges.Outcome.UpToDate =>
          ()
    stopped.getOrElse(Outcome.Rebased(target.branch, replayed))

  /**
    * Replays into a branch of its own, then re-creates `source` from the same fork with the result,
    * when `source` is still at version `head`. A commit that lands while `source` is being dropped
    * is replayed too. Should a failure stop it after `source` is dropped, the temporary branch,
    * which the error names, holds the result
    */
  private def inPlace(
      c: LogCatalog,
      source: LogCatalog,
      head: Long,
      onto: LogCatalog,
      steps: Seq[Step],
      author: String
  ): Outcome =
    val name             = s"${source.branch}_rebase_${ULID.newULIDString.toLowerCase}"
    val temp             = onto.createBranch(name)
    def dropTemp(): Unit =
      try
        c.dropBranch(name)
      catch
        case e: WvletLangException =>
          warn(s"Can't drop branch ${name}: ${e.getMessage}")
    val replayed =
      try
        replay(source, steps, c.onBranch(name), author) match
          case x: Outcome.Conflicts =>
            throw StatusCode
              .MERGE_CONFLICT
              .newException(
                s"Rebasing branch ${source.branch} onto ${onto.branch} conflicts at its version ${x
                    .version} (${x
                    .conflicts
                    .conflicts
                    .map(y => s"${y.name}/'${y.path}'")
                    .mkString(", ")}). Rebase it as another branch, settle the conflicts there, " +
                  "and run the rebase again"
              )
          case Outcome.Rebased(_, n) =>
            val now = c.onBranch(source.branch)
            if now.branchId != source.branchId || now.head != head then
              throw StatusCode
                .COMMIT_CONFLICT
                .newException(
                  s"Branch ${source.branch} changed during the rebase: run the rebase again"
                )
            n
      catch
        case e: Throwable =>
          dropTemp()
          throw e
    val done                                                               = c.onBranch(name)
    def replayAll(from: LogCatalog, steps: Seq[Step], to: LogCatalog): Int =
      replay(from, steps, to, author) match
        case Outcome.Rebased(_, n) =>
          n
        case x: Outcome.Conflicts =>
          // The source was dropped, so nobody could settle it
          StagedMerges.abort(to, Some(x.conflicts.id))
          throw StatusCode
            .UNEXPECTED_STATE
            .newException(
              s"Version ${x.version} of branch ${from.branch} conflicts at ${x
                  .conflicts
                  .conflicts
                  .map(y => s"${y.name}/'${y.path}'")
                  .mkString(", ")}, so it and any later ones were left out"
            )
    try
      c.dropBranch(source.branch)
      val late = replayAll(source, stepsAfter(source, head, LogMerges.clock(done, done.head)), done)
      onto.createBranch(source.branch, Some(temp.forkSeq))
      // The result replays without conflicts onto a fork at the same version
      replayAll(done, (temp.forkSeq + 1 to done.head).map(Step(_)), c.onBranch(source.branch))
      dropTemp()
      Outcome.Rebased(source.branch, replayed + late)
    catch
      // The drop was refused, such as for a branch that starts from it since
      // A store that can't list its branches now may have dropped this one
      case NonFatal(e) if Try(c.branches.exists(_.id == source.branchId)).getOrElse(false) =>
        dropTemp()
        throw e
      case NonFatal(e) =>
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(
            s"Rebasing branch ${source.branch} in place failed after dropping it: ${e
                .getMessage}. Branch ${name} holds the rebased changesets: rebase it as ${source
                .branch}, or merge it",
            e
          )

  end inPlace

end WorkspaceRebase
