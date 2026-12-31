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
package wvlet.lang.engine.catalog.lstore.git

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.CatalogOp
import wvlet.lang.engine.catalog.lstore.CatalogOp.AddFiles
import wvlet.lang.engine.catalog.lstore.CatalogSemantics
import wvlet.lang.engine.catalog.lstore.CatalogView
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.engine.catalog.lstore.LogChangesets
import wvlet.lang.engine.catalog.lstore.LogChangesets.Changeset
import wvlet.lang.engine.catalog.lstore.LogId
import wvlet.lang.engine.catalog.lstore.LogMerges
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.LogWorkspaces
import wvlet.lang.engine.catalog.lstore.LogWorkspaces.keyOf
import wvlet.lang.engine.catalog.lstore.StagedMerges
import wvlet.lang.engine.catalog.lstore.WorkspaceEntry
import wvlet.lang.engine.expr.Encoding
import wvlet.lang.engine.expr.Sha1
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogBranches
import wvlet.uni.log.LogSupport

import java.nio.charset.StandardCharsets
import scala.annotation.tailrec
import scala.collection.mutable

/**
  * One round of the git bridge between workspace `workspace` of `warehouse`'s database and branch
  * `options.branch` of `remote` (plans/2026-12-19-lstore-workspaces-phase6.md): import the remote's
  * new first-parent commits as changesets on branch `github_<branch>`, merge them into `main`, and
  * export `main`'s new changesets as commits, pushed as a compare-and-swap. Every commit crosses
  * once: imports land with a row of the workspace's sync table `<workspace>$git` under
  * `NoFileChangeSince`, and exports carry a `Wvlet-Changeset` trailer that the next round's walk
  * stops at
  */
class GitSync(
    warehouse: LogWarehouse,
    workspace: String,
    remote: GitRemote,
    options: GitSync.Options = GitSync.Options(),
    lfs: Option[GitLfs] = None
) extends LogSupport:
  import GitSync.*

  private val main: LogWarehouse =
    val w = warehouse.sibling()
    if w.branch != LogBranches.Main then
      w.useBranch(LogBranches.Main)
    w

  /** The key of the workspace's sync table */
  val syncKey: String = s"${workspace}${LogWarehouse.SyncTableSuffix}"

  /** The branch that takes the imported commits */
  val importBranch: String = importBranchOf(options.branch)

  /** The subscription of the workspace on main that `--follow` wakes on */
  val wakeName: String = wakeNameOf(workspace, remote.url, options.branch)

  private val databaseId = main.catalog.protocol.id
  private val mainId     = main.catalog.branchId

  // The pushes of this round that the remote refused although its branch hadn't moved
  private var refusals = 0

  /** Runs rounds until one pushes or has nothing to push; a moved remote starts another */
  def round(): Result =
    refusals = 0
    var result = attempt()
    var n      = 1
    while result.rejected && n < options.maxAttempts do
      info(s"${remote.url} didn't take the push: importing again")
      result = attempt().merged(result)
      n += 1
    if result.rejected then
      throw StatusCode
        .COMMIT_CONFLICT
        .newException(s"${remote.url} moved during each of ${n} pushes: run the sync again")
    result

  private def attempt(): Result =
    main.createSyncTable(syncKey, schema)
    val wsId = main
      .workspaceIdAt(workspace, main.catalog.head)
      .getOrElse(
        throw StatusCode.TABLE_NOT_FOUND.newException(s"Workspace not found: ${workspace}")
      )
    val tip   = remote.readRef(options.branch)
    val known = Option
      .when(hasImportBranch)(openImportBranch())
      .map(importedShas)
      .getOrElse(Set.empty)
    // The commits above the newest one either side holds, newest first
    val chain = mutable.ArrayBuffer.empty[GitLogEntry]
    var stop  = Option.empty[GitLogEntry]
    tip.foreach { t =>
      val it = remote.firstParents(t)
      while stop.isEmpty && it.hasNext do
        val e = it.next()
        if isOurs(e) || known(e.sha) then
          stop = Some(e)
        else
          chain += e
    }
    val unrelated = stop.isEmpty && chain.nonEmpty && hasFiles(main.catalog.latest, wsId)
    if unrelated && !options.allowUnrelated then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Workspace ${workspace} and ${remote.url} (${options
              .branch}) have unrelated histories: " +
            "sync an empty workspace or an empty repository, or merge them with --allow-unrelated"
        )
    var result = Result()
    if chain.nonEmpty || hasImportBranch then
      if !hasImportBranch then
        main.catalog.createBranch(importBranch)
      val imp = openImportBranch()
      // A round that stopped after its imports merges them first
      if chain.nonEmpty || unmergedImports(imp) then
        mergeImports(imp) match
          case Left(c) =>
            return result.copy(conflicts = Some(c))
          case Right(vs) =>
            result = result.copy(merged = vs)
      if chain.nonEmpty then
        // The import branch takes main's state first, so a merge that changes nothing on main since
        // the export maps to the imported commit
        mergeMain(imp)
        val (imported, skipped) = importCommits(imp, stop.map(_.sha), tip.get, chain.reverse.toSeq)
        result = result.copy(imported = imported, skipped = skipped)
        mergeImports(imp) match
          case Left(c) =>
            return result.copy(conflicts = Some(c))
          case Right(vs) =>
            result = result.copy(merged = result.merged ++ vs)
    end if
    exportChanges(wsId, tip) match
      case None =>
        result.copy(rejected = true)
      case Some((e, skips)) =>
        result.copy(exported = e, skipped = result.skipped ++ skips)

  end attempt

  // ---- The sync table ----

  private def hasImportBranch: Boolean = main.catalog.branches.exists(_.name == importBranch)

  private def openImportBranch(): LogWarehouse =
    val w = main.sibling()
    w.useBranch(importBranch)
    w.createSyncTable(syncKey, schema)
    w

  private def rowsOf(w: LogWarehouse, seq: Long): Seq[Row] = readRows(w, syncKey, seq)

  // Rows of older versions may hold the URL with a rest of its credentials
  private def isOfRemote(r: Row): Boolean = GitRemote.redact(r.remote) == remote.url

  private def importedShas(imp: LogWarehouse): Set[GitSha] = importedAt(imp, imp.catalog.head)

  private def importedAt(imp: LogWarehouse, seq: Long): Set[GitSha] =
    rowsOf(imp, seq)
      .filter(r => r.direction == Import && isOfRemote(r))
      .map(r => GitSha(r.sha))
      .toSet

  private def isOurs(e: GitLogEntry): Boolean = GitTrailers
    .changeset(e.message)
    .exists(t => t.databaseId == databaseId && t.branchId == mainId)

  private def hasFiles(view: CatalogView, id: LogId): Boolean = view.entries(id).hasNext

  // ---- Import ----

  private def mergeMain(imp: LogWarehouse): Unit =
    imp.mergeBranch(LogBranches.Main, None, None) match
      case c: StagedMerges.Outcome.Conflicts =>
        imp.abortMerge(Some(c.id))
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"Branch ${importBranch} doesn't take main's changes cleanly")
      case _ =>

  // Whether the import branch has imports of this workspace that main hasn't merged
  private def unmergedImports(imp: LogWarehouse): Boolean =
    val merged = mergedBefore(main.catalog, main.catalog.head + 1, imp.catalog.branchId)
    importsOf(imp).exists(_._1 > merged)

  // The import branch's imports of this workspace: (version, sha), in order
  private def importsOf(imp: LogWarehouse): Seq[(Long, GitSha)] =
    val c    = imp.catalog
    val head = c.head
    val ours = importedAt(imp, head)
    val fork = LogBranches.read(c.database, importBranch).map(_.forkSeq).getOrElse(0L)
    LogChangesets
      .read(c, fork, head)
      .flatMap(cs => cs.message.flatMap(GitTrailers.gitCommit).filter(ours).map(cs.seq -> _))

  /**
    * Merges the changesets of the import branch that main doesn't have: imports, and the states
    * that `takeGitState` made for them, of which main keeps its own files. Returns the versions of
    * main that brought imports
    */
  private def mergeImports(imp: LogWarehouse): Either[StagedMerges.Outcome.Conflicts, Seq[Long]] =
    val c    = imp.catalog
    val head = c.head
    val fork = LogBranches.read(c.database, importBranch).fold(0L)(_.forkSeq)
    // The newest version of the import branch that main has
    var merged    = mergedBefore(main.catalog, main.catalog.head + 1, c.branchId)
    val versions  = Seq.newBuilder[Long]
    var conflicts = Option.empty[StagedMerges.Outcome.Conflicts]
    // Up to where main lacks imports, or only states
    var imports                         = Option.empty[Long]
    var states                          = Option.empty[Long]
    def mergeImportsUpTo(v: Long): Unit =
      val message = s"Merge ${options.branch} of ${remote.url}"
      main.mergeBranch(importBranch, None, Some(message), Some(v)) match
        case c: StagedMerges.Outcome.Conflicts =>
          conflicts = Some(c)
        case StagedMerges.Outcome.Merged(at, _) =>
          versions += at
        case StagedMerges.Outcome.UpToDate =>
      merged = v
      imports = None
    def keepOurs(v: Long): Unit =
      main.mergeKeepingOurs(
        importBranch,
        v,
        s"Keep the changes that ${options.branch} of ${remote.url} doesn't have yet"
      )
      merged = v
      states = None
    def isImport(cs: Changeset): Boolean =
      cs.message.exists(GitTrailers.gitCommit(_).isDefined) ||
        cs.operations
          .exists {
            case _: CatalogOp.PutFiles | _: CatalogOp.DeleteFiles =>
              true
            case _ =>
              false
          }
    // A state, or a merge of a version of main that lacks what main merged since (another round's):
    // merging on top of that one would be criss-cross, and it has nothing that main lacks
    def isState(cs: Changeset): Boolean =
      cs.merge match
        case Some(m) =>
          m.branch == mainId && mergedBefore(main.catalog, m.seq + 1, c.branchId) < merged
        case None =>
          cs.message.exists(m => m.startsWith(GitState) && GitTrailers.gitCommit(m).isEmpty)
    LogChangesets
      .read(c, merged.max(fork), head)
      .foreach { cs =>
        if conflicts.isEmpty then
          if cs.merge.isDefined || !isImport(cs) || isState(cs) then
            if isState(cs) then
              imports.foreach(_ => mergeImportsUpTo(cs.seq - 1))
              states = Some(cs.seq)
          else
            states.foreach(keepOurs)
            imports = Some(cs.seq)
      }
    if conflicts.isEmpty then
      states.foreach(keepOurs)
      imports.foreach(_ => mergeImportsUpTo(head))
    conflicts.toLeft(versions.result())

  end mergeImports

  /**
    * Imports `commits` (oldest first, each above `after`) to the import branch, one changeset each,
    * skipping those another importer landed. Returns the imported shas and the skipped paths
    */
  private def importCommits(
      imp: LogWarehouse,
      after: Option[GitSha],
      tip: GitSha,
      commits: Seq[GitLogEntry]
  ): (Seq[GitSha], Seq[String]) =
    val wanted = commits.map(_.sha).toSet
    val stream = remote.fetch(after, tip)
    val blobs  = mutable.Map.empty[Int, Array[Byte]]
    val bySha  = mutable.Map.empty[GitSha, GitStreamCommand.Commit]
    stream.foreach {
      case GitStreamCommand.Blob(Some(m), _, data) =>
        blobs(m) = data
      case c: GitStreamCommand.Commit if c.originalOid.exists(wanted) =>
        bySha(c.originalOid.get) = c
      case _ =>
    }
    def commitOf(e: GitLogEntry) = bySha.getOrElse(
      e.sha,
      throw StatusCode.UNEXPECTED_STATE.newException(s"git fast-export left out commit ${e.sha}")
    )
    val imported = Seq.newBuilder[GitSha]
    val skipped  = Seq.newBuilder[String]
    // The version at which the import branch has the files of the parent of the next commit, but for
    // the changes given
    var base   = Option.empty[(Long, Seq[GitFileChange])]
    var parent = after
    commits
      .indices
      .foreach { i =>
        val e    = commits(i)
        val c    = commitOf(e)
        var done = false
        var n    = 0
        while !done do
          base = base.orElse(takeGitState(imp, parent, commits.drop(i).map(commitOf)))
          base match
            case None =>
              // Another importer landed it
              done = true
            case Some((b, resets)) =>
              val (puts, deletes, skips) = changesOf(
                imp,
                c.copy(changes = resets ++ c.changes),
                blobs
              )
              val author = c.author.getOrElse(c.committer)
              val row    = Seq[Any](
                e.sha.hex,
                Import,
                remote.url,
                options.branch,
                null,
                null,
                null,
                null,
                author.format,
                c.committer.format,
                skips.mkString("\n")
              )
              try
                base = Some(
                  imp.importChangeset(
                    workspace,
                    syncKey,
                    puts,
                    deletes,
                    GitTrailers.withGitCommit(c.message, e.sha),
                    s"${author.name} <${author.email}>",
                    schema,
                    row,
                    b,
                    pathsSince = Some(b)
                  ) -> Nil
                )
                imported += e.sha
                skipped ++= skips.map(s => s"${e.sha.abbreviated(10)} ${s}")
                skips.foreach(s => warn(s"Skipped ${s} of commit ${e.sha.abbreviated(10)}"))
                done = true
              catch
                case x: WvletLangException if x.statusCode == StatusCode.COMMIT_CONFLICT && n < 3 =>
                  // Another round imported commits, or merged main into the import branch
                  base = None
                  n += 1
          end match
        end while
        parent = Some(e.sha)
      }
    (imported.result(), skipped.result())

  end importCommits

  /**
    * Gives the paths that `commits` touch the content they have in `parent`, the commit below them,
    * on the import branch. It has main's changes, also those that git doesn't have yet, and an
    * imported commit holds whole files, so it would undo them. Main then merges that state keeping
    * its own files, which makes it the base for the merge of the imports. Without a parent the
    * state is empty, so the merge sees that both sides added files. Returns the version with that
    * state, or None when another importer landed the first of `commits`.
    *
    * A file that imports left which a force-push dropped is no change of main's, so the state keeps
    * it. The first of `commits` has to take it back, whether it touches the file or not: the
    * changes for that come with the version
    */
  private def takeGitState(
      imp: LogWarehouse,
      parent: Option[GitSha],
      commits: Seq[GitStreamCommand.Commit]
  ): Option[(Long, Seq[GitFileChange])] =
    // A root commit holds the whole tree
    val touches: String => Boolean =
      if parent.isEmpty then
        _ => true
      else
        touchedBy(commits.flatMap(_.changes))
    lazy val inGit = parent.fold(Map.empty)(remote.files)
    var state      = Option.empty[(Long, Seq[GitFileChange])]
    var landed     = false
    var n          = 0
    while state.isEmpty && !landed do
      val view = imp.catalog.latest
      if importedAt(imp, view.seq).exists(commits.head.originalOid.contains) then
        landed = true
      else
        val id   = imp.workspaceIdAt(workspace, view.seq).get
        val left =
          droppedImports(imp, id, parent)
            .collect {
              case (p, e)
                  if e.map(LogWorkspaces.keyOf) == view.entry(id, p).map(LogWorkspaces.keyOf) =>
                p
            }
            .toSet
        // A path can't be taken back while another file has the name of its folder, or is under it
        @tailrec
        def withoutClashes(ps: Set[String]): Set[String] =
          val others = view.entries(id).map(_._1) ++ inGit.keysIterator
          val near   = touchedBy(others.filterNot(ps).map(GitFileChange.Delete(_)).toSeq)
          val rest   = ps.filterNot(near)
          if rest.size == ps.size then
            ps
          else
            withoutClashes(rest)
        // Main has these as the dropped imports left them
        val dropped =
          if left.isEmpty then
            left
          else
            withoutClashes(left)
        def isSame(p: String, mode: GitMode, sha: GitSha): Boolean = view
          .entry(id, p)
          .exists { e =>
            modeOf(e) == mode && (
              GitObjects.blobSha(GitLfsPointer(e.sha256, e.bytes).toBytes) == sha ||
                GitObjects.blobSha(imp.readEntry(e)) == sha
            )
          }
        // What gives the paths that `wanted` takes their content in `parent`
        def changesTo(wanted: String => Boolean): Seq[GitFileChange] =
          val deletes =
            view
              .entries(id)
              .map(_._1)
              .filter(p => wanted(p) && !inGit.get(p).exists((mode, _) => isFile(mode)))
              .map(GitFileChange.Delete(_))
              .toSeq
          val puts = inGit
            .toSeq
            .sortBy(_._1)
            .collect {
              case (p, (mode, sha)) if wanted(p) && isFile(mode) && !isSame(p, mode, sha) =>
                GitFileChange.Modify(mode, GitDataRef.Object(sha), p)
            }
          deletes ++ puts
        lazy val resets =
          if dropped.isEmpty then
            Nil
          else
            changesTo(dropped)
        // On some commit in any case, as one without a parent would replace the whole tree
        val on   = parent.orElse(commits.head.originalOid).map(GitCommitRef.Object(_))
        val tree = commits.head.copy(from = on, changes = changesTo(p => touches(p) && !dropped(p)))
        val (changed, gone, _) = changesOf(imp, tree, Map.empty)
        if changed.isEmpty && gone.isEmpty then
          state = Some(view.seq -> resets)
        else
          try
            state = Some(
              imp.importChangeset(
                workspace,
                syncKey,
                changed,
                gone,
                s"${GitState}${parent.fold("nothing")(_.abbreviated(10))} of ${remote.url}",
                "wvlet",
                schema,
                Nil,
                view.seq,
                pathsSince = Some(view.seq)
              ) -> resets
            )
          catch
            case x: WvletLangException if x.statusCode == StatusCode.COMMIT_CONFLICT && n < 3 =>
              n += 1
      end if
    end while
    // Also a state that another round of this workspace made
    if state.isDefined then
      mergeImports(imp)
        .left
        .foreach(c =>
          throw StatusCode
            .MERGE_CONFLICT
            .newException(
              s"Merge ${c.id} of branch ${importBranch} has conflicts: settle them first"
            )
        )
    state

  end takeGitState

  /**
    * The files, by path, that imports wrote after commit `parent`, as the last one left them: when
    * `parent` is the commit below new ones, a force-push took these imports out of the git branch
    */
  private def droppedImports(
      imp: LogWarehouse,
      id: LogId,
      parent: Option[GitSha]
  ): Map[String, Option[WorkspaceEntry]] =
    val imports = importsOf(imp)
    val since   =
      parent.fold(0L) { p =>
        imports
          .find(_._2 == p)
          .map(_._1)
          .orElse(
            rowsOf(main, main.catalog.head)
              .find(r => r.direction == Export && r.remote == remote.url && r.sha == p.hex)
              .flatMap(_.version)
              // An export holds the imports that main had merged by then
              .map(v => mergedBefore(main.catalog, v + 1, imp.catalog.branchId))
          )
          .getOrElse(Long.MaxValue)
      }
    val dropped = imports.map(_._1).filter(_ > since)
    if dropped.isEmpty then
      Map.empty
    else
      val c    = imp.catalog
      val from = dropped.head - 1
      LogWorkspaces
        .txChanges(c.at(from), id, LogChangesets.read(c, from, dropped.last))
        .filter(_.changeset.exists(cs => dropped.contains(cs.seq)))
        .map(p => p.path -> p.neu)
        .toMap

  end droppedImports

  private def changesOf(
      imp: LogWarehouse,
      c: GitStreamCommand.Commit,
      blobs: collection.Map[Int, Array[Byte]]
  ): (Seq[LogWorkspaces.Upload], Seq[String], Seq[String]) = GitSync.changesOf(
    imp,
    workspace,
    c,
    blobs,
    remote.readBlob,
    resolveLfs(lfs, c, s"${remote.url} has no LFS server: pass --lfs-url")
  )

  // ---- Export ----

  /**
    * Exports main's changesets after the newest one the remote holds, and pushes them on `tip`.
    * Returns the exported shas and the skipped files, or None when the remote moved
    */
  private def exportChanges(wsId: LogId, tip: Option[GitSha]): Option[(Seq[GitSha], Seq[String])] =
    val c      = main.catalog
    val head   = c.head
    val rows   = rowsOf(main, head).filter(isOfRemote)
    val mapped =
      rows
        .filter(_.direction == Merge)
        .map(r => GitSha(r.sha) -> (r.version.get, r.txOrdinal.get.toInt))
        .toMap
    val recorded =
      rows.filter(r => r.direction == Export || r.direction == Merge).map(r => GitSha(r.sha)).toSet
    // The newest commit of the remote's chain that holds a changeset of main: ours or mapped
    var parent   = Option.empty[GitSha]
    var cursor   = (wsId.seq - 1, Int.MaxValue)
    val backfill = Seq.newBuilder[Seq[Any]]
    tip.foreach { t =>
      val it    = remote.firstParents(t)
      var found = false
      while !found && it.hasNext do
        val e = it.next()
        GitTrailers.changeset(e.message).filter(_ => isOurs(e)) match
          case Some(tr) =>
            found = true
            parent = Some(e.sha)
            cursor = (tr.version, tr.txOrdinal)
            // A round that stopped after its push records the commits it pushed
            var x = Option(e)
            while x.exists(isOurs) && !recorded(x.get.sha) do
              val tr2 = GitTrailers.changeset(x.get.message).get
              backfill +=
                exportRow(
                  x.get.sha,
                  (tr2.version, tr2.txOrdinal),
                  (tr2.version, tr2.txOrdinal),
                  "",
                  ""
                )
              x = Option.when(it.hasNext)(it.next())
          case None =>
            mapped
              .get(e.sha)
              .foreach { cs =>
                found = true
                parent = Some(e.sha)
                cursor = cs
              }
    }
    val imp                   = Option.when(hasImportBranch)(openImportBranch())
    val impId                 = imp.map(_.catalog.branchId)
    lazy val importsByVersion = imp.map(importsOf).getOrElse(Nil)
    // The first and last import that a merge at `at` of the import branch's version `seq` brought
    // to main
    def importedBy(at: Long, seq: Long): Option[(GitSha, GitSha)] =
      val before = mergedBefore(c, at, impId.get)
      val shas   = importsByVersion.filter((v, _) => v > before && v <= seq).map(_._2)
      shas.headOption.map(_ -> shas.last)
    val start      = (cursor._1 - 1).max(0L)
    val all        = LogChangesets.read(c, start, head)
    val changesets = all.filter(x =>
      x.seq > cursor._1 || (x.seq == cursor._1 && x.ordinal > cursor._2)
    )
    val changes = LogWorkspaces
      .txChanges(c.at(start), wsId, all)
      .groupBy(x => (x.changeset.get.seq, x.changeset.get.ordinal))
    val commands = Seq.newBuilder[GitStreamCommand]
    val emitted  = mutable.ArrayBuffer.empty[(Int, (Long, Int), (Long, Int), GitIdent, GitIdent)]
    val mappings = Seq.newBuilder[Seq[Any]]
    var pending  = Vector.empty[Changeset]
    var from: Option[GitCommitRef] = parent.map(GitCommitRef.Object(_))
    var mark                       = 0
    val skipped                    = Seq.newBuilder[String]
    // The files that the commits from `first` to `sha` changed and of which main's `view` holds
    // what the import branch had at `seq`, with what `sha` has at each: a commit also has what a
    // workspace can't hold, such as symlinks, or holds in another form, such as LFS pointers. Paths
    // at a folder of main's files, or below one of its files, are left out: main's files stay
    def filesOf(
        first: GitSha,
        sha: GitSha,
        seq: Long,
        view: CatalogView
    ): Map[String, Option[(GitMode, GitSha)]] =
      val before =
        remote
          .firstParents(first)
          .next()
          .parents
          .headOption
          .fold(Map.empty[String, (GitMode, GitSha)])(remote.files)
      val after  = remote.files(sha)
      val theirs = imp.get.catalog.at(seq)
      (before.keySet ++ after.keySet)
        .iterator
        .filter(p => before.get(p) != after.get(p))
        .filter(p => view.entry(wsId, p).map(keyOf) == theirs.entry(wsId, p).map(keyOf))
        .filter(p => view.entriesUnder(wsId, s"${p}/").isEmpty)
        .filterNot(p =>
          p.indices.exists(i => p(i) == '/' && view.entry(wsId, p.substring(0, i)).isDefined)
        )
        .map(p => p -> after.get(p))
        .toMap
    // `second` is the merged commit, with the files that the commit takes from it
    def emit(
        group: Vector[Changeset],
        second: Option[(GitSha, Map[String, Option[(GitMode, GitSha)]])],
        title: Option[String]
    ): Unit =
      val last = group.last
      val net  = mutable.TreeMap.empty[String, Option[WorkspaceEntry]]
      group.foreach(g =>
        changes.getOrElse((g.seq, g.ordinal), Nil).foreach(p => net(p.path) = p.neu)
      )
      lazy val view                             = c.at(last.seq)
      def attributes(p: String): Option[String] = view
        .entry(wsId, p)
        .map(e => Encoding.utf8(main.readEntry(e)))
      val uploads = Seq.newBuilder[(GitLfsPointer, () => Array[Byte])]
      val taken   = second.fold(Map.empty)(_._2)
      val own     = net
        .toSeq
        .filterNot((p, _) => taken.contains(p))
        .flatMap {
          case (p, Some(e)) =>
            exportAs(
              p,
              e,
              attributes,
              lfs.isDefined,
              s"${remote.url} has no LFS server",
              options
            ) match
              case ExportAs.Content =>
                Some(GitFileChange.Modify(modeOf(e), GitDataRef.Inline(main.readEntry(e)), p))
              case ExportAs.Pointer(ptr) =>
                uploads += ptr -> (() => main.readEntry(e))
                Some(GitFileChange.Modify(modeOf(e), GitDataRef.Inline(ptr.toBytes), p))
              case ExportAs.Skipped(why) =>
                warn(s"Skipped ${why}")
                skipped += why
                None
          case (p, None) =>
            Some(GitFileChange.Delete(p))
        }
      val theirs = taken
        .toSeq
        .sortBy(_._1)
        .map {
          case (p, Some((mode, sha))) =>
            GitFileChange.Modify(mode, GitDataRef.Object(sha), p)
          case (p, None) =>
            GitFileChange.Delete(p)
        }
      // A delete of a path also deletes the files under it, so deletes come first
      val (deletes, puts) = (own ++ theirs).partition {
        case _: GitFileChange.Delete =>
          true
        case _ =>
          false
      }
      lfs.foreach(_.upload(uploads.result()))
      val (author, committer, message) = exportFields(group, title, databaseId, mainId, options)
      mark += 1
      commands +=
        GitStreamCommand.Commit(
          ExportRef,
          Some(mark),
          None,
          Some(author),
          committer,
          message,
          from,
          second.map((sha, _) => GitCommitRef.Object(sha)).toSeq,
          deletes ++ puts
        )
      emitted +=
        ((mark, (group.head.seq, group.head.ordinal), (last.seq, last.ordinal), author, committer))
      from = Some(GitCommitRef.Mark(mark))
    end emit

    changesets.foreach { cs =>
      val key     = (cs.seq, cs.ordinal)
      val changed = changes.contains(key)
      val x       = cs
        .merge
        .filter(m => impId.contains(m.branch))
        .flatMap(m => importedBy(cs.seq, m.seq).map(m -> _))
      x match
        case Some((m, (first, sha))) if !from.contains(GitCommitRef.Object(sha)) =>
          if emitted.isEmpty && pending.isEmpty && sameState(c.at(cs.seq), wsId, imp.get, m.seq)
          then
            // main holds the imported commit's tree: the commit is its export
            mappings +=
              Seq[Any](
                sha.hex,
                Merge,
                remote.url,
                options.branch,
                cs.seq,
                cs.ordinal.toLong,
                cs.seq,
                cs.ordinal.toLong,
                "",
                "",
                ""
              )
            from = Some(GitCommitRef.Object(sha))
            parent = Some(sha)
          else
            val files = filesOf(first, sha, m.seq, c.at(cs.seq))
            emit(
              pending :+ cs,
              Some(sha -> files),
              Some(cs.message.getOrElse(s"Merge ${options.branch}"))
            )
            pending = Vector.empty
        case _ if changed =>
          pending :+= cs
          if cs.message.isDefined then
            emit(pending, None, None)
            pending = Vector.empty
        case _ =>
      end match
    }
    if pending.nonEmpty then
      emit(pending, None, None)
    val pendingRows = backfill.result() ++ mappings.result()
    if emitted.isEmpty then
      appendRows(pendingRows)
      return Some((Nil, skipped.result()))
    remote.push(options.branch, commands.result(), mark, tip) match
      case GitPushResult.Rejected(reason) =>
        info(s"Push to ${remote.url} rejected: ${reason}")
        if remote.readRef(options.branch) == tip then
          refusals += 1
          // The first one may be the lock of another push that then failed
          if refusals > 1 then
            throw StatusCode
              .PERMISSION_DENIED
              .newException(s"${remote.url} refused the push to ${options.branch}: ${reason}")
        None
      case GitPushResult.Pushed(shas) =>
        val pushed = emitted.map(e => shas(e._1)).toSeq
        appendRows(
          pendingRows ++
            emitted.map((m, first, last, a, cm) =>
              exportRow(shas(m), first, last, a.format, cm.format)
            )
        )
        Some((pushed, skipped.result()))

  end exportChanges

  private def exportRow(
      sha: GitSha,
      first: (Long, Int),
      last: (Long, Int),
      author: String,
      committer: String
  ): Seq[Any] = Seq[Any](
    sha.hex,
    Export,
    remote.url,
    options.branch,
    last._1,
    last._2.toLong,
    first._1,
    first._2.toLong,
    author,
    committer,
    ""
  )

  private def appendRows(rows: Seq[Seq[Any]]): Unit =
    if rows.nonEmpty then
      main.append(
        syncKey,
        schema,
        Seq(wvlet.lang.engine.catalog.lstore.LogSystemTables.batchOf(schema, rows))
      )

  // Whether workspace `id` at `view` of main holds what the import branch held at `seq`
  private def sameState(view: CatalogView, id: LogId, imp: LogWarehouse, seq: Long): Boolean =
    val theirs               = imp.catalog.at(seq)
    def keys(v: CatalogView) = v.entries(id).map((p, e) => p -> keyOf(e)).toSeq
    keys(view) == keys(theirs)

end GitSync

object GitSync:
  /** The settings of a round */
  case class Options(
      branch: String = "main",
      allowUnrelated: Boolean = false,
      committerName: String = "Wvlet",
      committerEmail: String = "noreply@wvlet.org",
      maxAttempts: Int = 3,
      lfsThreshold: Long = 50L * 1024 * 1024
  ):
    def withBranch(b: String): Options                      = copy(branch = b)
    def withAllowUnrelated(b: Boolean): Options             = copy(allowUnrelated = b)
    def withCommitterName(name: String): Options            = copy(committerName = name)
    def withCommitterEmail(email: String): Options          = copy(committerEmail = email)
    def withCommitter(name: String, email: String): Options = copy(
      committerName = name,
      committerEmail = email
    )

    def withMaxAttempts(n: Int): Options = copy(maxAttempts = n)

    /** Files larger than `bytes` export as Git LFS pointers, or are skipped without LFS */
    def withLfsThreshold(bytes: Long): Options = copy(lfsThreshold = bytes)

  /** What a round did */
  case class Result(
      imported: Seq[GitSha] = Nil,
      exported: Seq[GitSha] = Nil,
      skipped: Seq[String] = Nil,
      merged: Seq[Long] = Nil,
      conflicts: Option[StagedMerges.Outcome.Conflicts] = None,
      rejected: Boolean = false
  ):
    // The result of a retry after `earlier`, which pushed nothing
    private[git] def merged(earlier: Result): Result = copy(
      imported = earlier.imported ++ imported,
      skipped = earlier.skipped ++ skipped,
      merged = earlier.merged ++ merged
    )

  /** A row of a sync table */
  case class Row(
      sha: String,
      direction: String,
      remote: String,
      ref: String,
      version: Option[Long],
      txOrdinal: Option[Long],
      firstVersion: Option[Long],
      firstTxOrdinal: Option[Long],
      author: String,
      committer: String,
      skipped: String
  )

  val Import = "import"
  val Export = "export"
  val Merge  = "merge"

  // The start of the message of a changeset that gives files the content of a git commit
  private val GitState = "Take the files that commits change from "

  private val ExportRef = "refs/wvlet/export"

  /**
    * The columns of a sync table: per commit, its sha, `import`, `export`, or `merge` (a merge on
    * main that holds an imported commit's tree), the remote and git branch, the last and first
    * changeset of main it holds (none for an import, whose changeset is its own transaction), its
    * author and committer lines, and the paths an import skipped, one per line
    */
  val schema: Schema = Schema(
    IndexedSeq(
      Field("sha", PType.Str),
      Field("direction", PType.Str),
      Field("remote", PType.Str),
      Field("ref", PType.Str),
      Field("version", PType.Int64),
      Field("tx_ordinal", PType.Int64),
      Field("first_version", PType.Int64),
      Field("first_tx_ordinal", PType.Int64),
      Field("author", PType.Str),
      Field("committer", PType.Str),
      Field("skipped", PType.Str)
    )
  )

  /**
    * The name of [[GitSync.wakeName]]: `git_` and a hash of the workspace, the remote's URL, and
    * the branch, so each pair of a workspace and a branch has its own
    */
  def wakeNameOf(workspace: String, url: String, branch: String): String =
    val h = Sha1()
      .update(s"${workspace}\n${url}\n${branch}".getBytes(StandardCharsets.UTF_8))
      .hexDigest()
      .take(16)
    s"git_${h}"

  /**
    * The branch that takes the commits of git branch `branch`: `github_` and the name lower-cased,
    * other characters than letters, digits, and `_` as `_`, with a short hash of the name when that
    * changed it
    */
  def importBranchOf(branch: String): String =
    val escaped = branch
      .toLowerCase
      .map(c =>
        if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' then
          c
        else
          '_'
      )
    if escaped == branch then
      s"github_${escaped}"
    else
      val h = Sha1().update(branch.getBytes(StandardCharsets.UTF_8)).hexDigest().take(7)
      s"github_${escaped}_${h}"

  /**
    * The version of branch `branchId` that `main` had merged before its version `seq`, 0 for none
    */
  def mergedBefore(main: LogCatalog, seq: Long, branchId: String): Long = LogMerges
    .clock(main, seq - 1)
    .getOrElse(branchId, 0L)

  // Whether a path is one that `changes` write or delete, is under it, or is a folder of it
  private def touchedBy(changes: Seq[GitFileChange]): String => Boolean =
    def foldersOf(p: String): Seq[String] = p.split('/').toSeq.inits.map(_.mkString("/")).toSeq.tail
    val paths                             =
      changes
        .flatMap {
          case GitFileChange.Modify(_, _, p) =>
            Seq(p)
          case GitFileChange.Delete(p) =>
            Seq(p)
          case GitFileChange.Rename(from, to) =>
            Seq(from, to)
          case GitFileChange.Copy(from, to) =>
            Seq(from, to)
          case GitFileChange.DeleteAll =>
            // The folder of everything
            Seq("")
        }
        .toSet
    val folders = paths.flatMap(foldersOf) - ""
    p => paths(p) || folders(p) || foldersOf(p).exists(paths)

  /** The rows of sync table `syncKey` at version `seq` of `w`'s branch, none without the table */
  def readRows(w: LogWarehouse, syncKey: String, seq: Long): Seq[Row] =
    val t =
      try
        w.tableAtVersion(syncKey, seq, "git")
      catch
        case e: WvletLangException if e.statusCode == StatusCode.TABLE_NOT_FOUND =>
          return Nil
    t.scan(ScanSpec())
      .flatMap { b =>
        (0 until b.size).map { r =>
          def s(c: Int): String =
            val v = b.column(c).get(r)
            if v == null then
              ""
            else
              v.toString
          def l(c: Int): Option[Long] = Option(b.column(c).get(r)).map(_.toString.toLong)
          Row(s(0), s(1), s(2), s(3), l(4), l(5), l(6), l(7), s(8), s(9), s(10))
        }
      }
      .toSeq

  /**
    * The puts, deletes, and skipped paths (with why) of commit `c` against the head of `imp`'s
    * workspace `workspace`: blobs by mark come from `blobs`, and by id from `readBlob`; `resolve`
    * may replace the files the commit leaves (Git LFS pointers) before the no-op filter
    */
  def changesOf(
      imp: LogWarehouse,
      workspace: String,
      c: GitStreamCommand.Commit,
      blobs: collection.Map[Int, Array[Byte]],
      readBlob: GitSha => Array[Byte],
      resolve: (
          mutable.Map[String, Option[LogWorkspaces.Upload]],
          String => Option[LogWorkspaces.Upload]
      ) => Unit = (_, _) => ()
  ): (Seq[LogWorkspaces.Upload], Seq[String], Seq[String]) =
    val view  = imp.catalog.latest
    val id    = imp.workspaceIdAt(workspace, view.seq).get
    val state = mutable.LinkedHashMap.empty[String, Option[LogWorkspaces.Upload]]
    val skips = Seq.newBuilder[String]
    def current(path: String): Option[LogWorkspaces.Upload] = state.getOrElse(
      path,
      view
        .entry(id, path)
        .map(e => LogWorkspaces.Upload(path, imp.readEntry(e), e.contentType, e.mode, e.metadata))
    )
    def deleteAll(): Unit =
      view.entries(id).foreach((p, _) => state(p) = None)
      state.keys.toSeq.foreach(p => state(p) = None)
    def bytesOf(d: GitDataRef): Array[Byte] =
      d match
        case GitDataRef.Inline(b) =>
          b
        case GitDataRef.Mark(m) =>
          blobs.getOrElse(
            m,
            throw StatusCode.UNEXPECTED_STATE.newException(s"git fast-export has no blob :${m}")
          )
        case GitDataRef.Object(sha) =>
          readBlob(sha)
    // The workspace can't hold what the commit has at `path`, so it holds nothing there
    def skip(path: String, what: String): Unit =
      skips += s"${path}: ${what}"
      if current(path).isDefined then
        state(path) = None
    def isPath(path: String) = CatalogSemantics.checkLogicalPath(path).isEmpty
    // A name that isn't UTF-8 was read with replacement characters, so two of them may be equal
    def valid(path: String): Boolean =
      isPath(path) && (!path.contains('\ufffd') || view.entry(id, path).isDefined)
    // A root commit holds its whole tree
    if c.from.isEmpty then
      deleteAll()
    c.changes
      .foreach {
        case GitFileChange.Modify(mode, data, path) =>
          mode match
            case GitMode.Symlink =>
              skip(path, "a symlink")
            case GitMode.Gitlink =>
              skip(path, "a submodule")
            case GitMode.Tree =>
              skip(path, "a tree")
            case _ if !valid(path) =>
              skips += s"${path}: not a workspace path"
            case _ =>
              val m =
                if mode == GitMode.Executable then
                  WorkspaceEntry.ExecutableMode
                else
                  WorkspaceEntry.FileMode
              // git has neither the content type nor the metadata, so the file keeps its own
              val prev = view.entry(id, path)
              state(path) = Some(
                LogWorkspaces.Upload(
                  path,
                  bytesOf(data),
                  prev.flatMap(_.contentType),
                  m,
                  prev.map(_.metadata).getOrElse(Nil)
                )
              )
        case GitFileChange.Delete(path) =>
          if isPath(path) then
            // The files under a deleted folder go too, but not those that this commit wrote: when a
            // folder takes the name of a file, git fast-export writes its files before the delete
            val under =
              view
                .entriesUnder(id, s"${path}/")
                .map(_._1)
                .filterNot(p => state.get(p).exists(_.isDefined))
                .toSeq
            (path +: under).foreach(p => state(p) = None)
        case GitFileChange.Rename(from, to) =>
          val f = current(from)
          state(from) = None
          if valid(to) then
            f.foreach(u => state(to) = Some(u.copy(path = to)))
          else
            skips += s"${to}: not a workspace path"
        case GitFileChange.Copy(from, to) =>
          if valid(to) then
            current(from).foreach(u => state(to) = Some(u.copy(path = to)))
          else
            skips += s"${to}: not a workspace path"
        case GitFileChange.DeleteAll =>
          deleteAll()
      }
    resolve(state, current)
    // A put of what the path holds already is no change
    val puts =
      state
        .collect { case (p, Some(u)) =>
          u
        }
        .filterNot { u =>
          view
            .entry(id, u.path)
            .exists(e => e.mode == u.mode && e.sha256 == Encoding.sha256(u.bytes))
        }
        .toSeq
    val deletes =
      state
        .collect { case (p, None) =>
          p
        }
        .toSeq
    (puts, deletes, skips.result())

  end changesOf

  /** How a workspace file exports to git */
  enum ExportAs:
    /** As its content */
    case Content

    /** As Git LFS pointer `pointer`, after its content goes to the LFS server */
    case Pointer(pointer: GitLfsPointer)

    /** Not at all, for reason `why` (`<path>: <bytes> bytes, <reason>`) */
    case Skipped(why: String)

  /**
    * How file `e` at `path` exports: a file over `options.lfsThreshold` becomes an LFS pointer when
    * the `.gitattributes` files that `attributes` reads (by path) give it `filter=lfs` and there is
    * an LFS server (`hasLfs`; `noLfs` says why not), and is skipped otherwise
    */
  def exportAs(
      path: String,
      e: WorkspaceEntry,
      attributes: String => Option[String],
      hasLfs: Boolean,
      noLfs: => String,
      options: Options
  ): ExportAs =
    if e.bytes <= options.lfsThreshold then
      ExportAs.Content
    else if !GitAttributes.isLfs(path, attributes) then
      ExportAs.Skipped(
        s"${path}: ${e.bytes} bytes, over the LFS threshold, and .gitattributes doesn't give it " +
          "filter=lfs"
      )
    else if !hasLfs then
      ExportAs.Skipped(s"${path}: ${e.bytes} bytes, tracked by Git LFS, and ${noLfs}")
    else
      ExportAs.Pointer(GitLfsPointer(e.sha256, e.bytes))

  // Whether a workspace holds what git has with mode `mode`
  private def isFile(mode: GitMode): Boolean = mode == GitMode.File || mode == GitMode.Executable

  /** The git mode of workspace file `e` */
  def modeOf(e: WorkspaceEntry): GitMode =
    if e.mode == WorkspaceEntry.ExecutableMode then
      GitMode.Executable
    else
      GitMode.File

  /**
    * A `resolve` hook of [[changesOf]] that replaces the LFS pointers of commit `c` at paths
    * `.gitattributes` tracks with their content from `lfs`. Without a server, such a pointer fails
    * the commit, with `noLfs` saying why
    */
  def resolveLfs(lfs: Option[GitLfs], c: GitStreamCommand.Commit, noLfs: => String)(
      state: mutable.Map[String, Option[LogWorkspaces.Upload]],
      current: String => Option[LogWorkspaces.Upload]
  ): Unit =
    def attributes(p: String): Option[String] = current(p).map(u => Encoding.utf8(u.bytes))
    val pointers                              = state
      .toSeq
      .flatMap {
        case (p, Some(u)) =>
          GitLfsPointer.parse(u.bytes).map(ptr => (p, u, ptr))
        case _ =>
          None
      }
      .filter((p, _, _) => GitAttributes.isLfs(p, attributes))
    if pointers.nonEmpty then
      val server = lfs.getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Commit ${c.originalOid.fold("")(_.abbreviated(10))} has Git LFS file " +
              s"${pointers.head._1}, and ${noLfs}"
          )
      )
      val content = server.download(pointers.map(_._3).distinct)
      pointers.foreach((p, u, ptr) => state(p) = Some(u.copy(bytes = content(ptr.oid))))

  /**
    * The author, committer, and message of the commit that exports `group` (changesets of branch
    * `branchId`, oldest first): titled `title`, or the last message of the group, or its count,
    * with the `Wvlet-Changeset` trailer of its last changeset
    */
  def exportFields(
      group: Seq[Changeset],
      title: Option[String],
      databaseId: String,
      branchId: String,
      options: Options
  ): (GitIdent, GitIdent, String) =
    val last = group.last
    val text = title
      .orElse(group.reverseIterator.flatMap(_.message).nextOption())
      .getOrElse(
        if group.size == 1 then
          "1 changeset"
        else
          s"${group.size} changesets"
      )
    val message = GitTrailers.withChangeset(
      text.stripTrailing() + "\n",
      GitChangesetTrailer(databaseId, branchId, last.seq, last.ordinal)
    )
    val (name, email) = identityOf(last.tx.author)
    val author        = GitIdent.at(name, email, last.batch.timeMillis)
    val committer     = GitIdent.at(
      options.committerName,
      options.committerEmail,
      last.batch.timeMillis
    )
    (author, committer, message)

  private val NamePattern = """\s*(.*?)\s*<([^<>]*)>\s*""".r

  /**
    * The name and email of a changeset's author: `Name <email>`, or a noreply address made from it
    */
  def identityOf(author: String): (String, String) =
    author match
      case NamePattern(name, email) if email.nonEmpty =>
        (
          if name.isEmpty then
            email
          else
            name
          ,
          email
        )
      case other =>
        val slug = other
          .toLowerCase
          .map(c =>
            if c.isLetterOrDigit || c == '.' || c == '-' then
              c
            else
              '-'
          )
        (other.filterNot(c => "<>\r\n".contains(c)).trim, s"${slug}@users.noreply.wvlet.org")

end GitSync
