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
import wvlet.lang.engine.catalog.lstore.LogChangesets
import wvlet.lang.engine.catalog.lstore.LogChangesets.Changeset
import wvlet.lang.engine.catalog.lstore.LogMerges
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.LogWorkspaces
import wvlet.lang.engine.catalog.lstore.WorkspaceEntry
import wvlet.lang.engine.expr.Encoding
import wvlet.lang.lstore.LogBranches
import wvlet.uni.log.LogSupport

import scala.collection.mutable

/**
  * The git history of workspace `workspace` on the branches of `warehouse`'s database, as
  * `git-remote-wvlet` serves and takes it (plans/2026-12-19-lstore-workspaces-phase6.md).
  *
  * A branch's history is its changesets that change the workspace, made into commits as [[GitSync]]
  * exports them: checkpoints fold into the next changeset with a message. Groups that sync recorded
  * in `<workspace>$git`, or that a clone saw before, stay as they were. A changeset imported from
  * git is re-created from its `$git` author and committer lines and its message without the
  * `Git-Commit` trailer, so a linear, unsigned commit keeps its id.
  *
  * Files export as sync exports them ([[GitSync.exportAs]]): one over `options.lfsThreshold` that
  * `.gitattributes` tracks becomes a Git LFS pointer, its content uploaded to `lfs`, and pushed
  * pointers are resolved through `lfs`. A commit that came from git is re-created as git-lfs wrote
  * it instead: every file `.gitattributes` tracks is a pointer when there is an LFS server, and no
  * file is skipped. `noLfs` says why a file can't use LFS without a server
  */
class GitHistory(
    warehouse: LogWarehouse,
    workspace: String,
    options: GitSync.Options = GitSync.Options(),
    lfs: Option[GitLfs] = None,
    noLfs: String = "there is no LFS server"
) extends LogSupport:
  import GitHistory.*
  import GitSync.Row

  private val syncKey    = s"${workspace}${LogWarehouse.SyncTableSuffix}"
  private val databaseId = warehouse.catalog.protocol.id

  /** The warehouse on branch `branch` */
  def open(branch: String): LogWarehouse =
    val w = warehouse.sibling()
    if w.branch != branch then
      w.useBranch(branch)
    w

  /** Whether the database has branch `branch` */
  def hasBranch(branch: String): Boolean =
    branch == LogBranches.Main || warehouse.catalog.branches.exists(_.name == branch)

  /** The branches whose workspace has at least one commit, main first */
  def branches: Seq[String] =
    val names = LogBranches.Main +: warehouse.catalog.branches.map(_.name).sorted
    names.filter(b => hasHistory(open(b)))

  /** Whether branch `branch` has a commit of the workspace */
  def hasHistory(branch: String): Boolean = hasBranch(branch) && hasHistory(open(branch))

  private def hasHistory(w: LogWarehouse): Boolean =
    val head = w.catalog.head
    w.workspaceIdAt(workspace, head)
      .exists { id =>
        val all = LogChangesets.read(w.catalog, id.seq - 1, head)
        LogWorkspaces.txChanges(w.catalog.at(id.seq - 1), id, all).nonEmpty
      }

  /**
    * The commits of branch `branch` written to git ref `ref`. Commits whose identity is in `known`
    * (identity to mark) are git's already and aren't written again; `groups` maps the first
    * transaction id of each group served before to its last one. Every commit the walk passes is
    * added to `known`, and new ones take marks from `nextMark`
    */
  def walk(
      branch: String,
      ref: String,
      known: mutable.Map[String, Int],
      groups: collection.Map[String, String],
      nextMark: () => Int
  ): Walk = Walker(open(branch), ref, known, groups, nextMark).run()

  private class Walker(
      w: LogWarehouse,
      ref: String,
      known: mutable.Map[String, Int],
      groups: collection.Map[String, String],
      nextMark: () => Int
  ):
    private val c    = w.catalog
    private val head = c.head
    private val wsId = w
      .workspaceIdAt(workspace, head)
      .getOrElse(
        throw StatusCode
          .TABLE_NOT_FOUND
          .newException(s"Branch ${w.branch} has no workspace ${workspace}")
      )

    private val rows: Seq[Row]                = GitSync.readRows(w, syncKey, head)
    private val imports: Map[GitSha, Row]     = importRows(rows)
    private val exportsByFirst: Map[Key, Row] =
      rows
        .filter(r => r.direction == GitSync.Export && r.version.isDefined)
        .map(r =>
          (r.firstVersion.getOrElse(r.version.get), r.firstTxOrdinal.getOrElse(r.txOrdinal.get)) ->
            r
        )
        .toMap

    private val merged: Map[Key, GitSha] =
      rows
        .filter(r => r.direction == GitSync.Merge && r.version.isDefined)
        .map(r => (r.version.get, r.txOrdinal.get) -> GitSha(r.sha))
        .toMap

    private val commands = Seq.newBuilder[GitStreamCommand]
    private val emitted  = Seq.newBuilder[Emitted]
    // The tree of each commit the walk passed, and the marks of commits with a recorded id
    private val states   = mutable.Map.empty[Int, Map[String, WorkspaceEntry]]
    private val shaMarks = mutable.Map.empty[GitSha, Int]
    private val blobShas = mutable.Map.empty[(String, Boolean), GitSha]
    private val uploads  = mutable.LinkedHashMap.empty[GitLfsPointer, () => Array[Byte]]
    // `.gitattributes` texts by sha256
    private val attributeTexts = mutable.Map.empty[String, String]

    private var live    = Map.empty[String, WorkspaceEntry]
    private var from    = Option.empty[Int]
    private var pending = Vector.empty[Changeset]

    private def owner(seq: Long): String = c
      .lineage
      .find(r => seq > r.from && seq <= r.to)
      .map(_.branchId)
      .getOrElse(LogBranches.Main)

    def run(): Walk =
      val start   = wsId.seq - 1
      val all     = LogChangesets.read(c, start, head).toIndexedSeq
      val changes = LogWorkspaces
        .txChanges(c.at(start), wsId, all)
        .groupBy(p => keyOf(p.changeset.get))
      def advance(cs: Changeset): Unit = changes
        .getOrElse(keyOf(cs), Nil)
        .foreach { p =>
          p.neu match
            case Some(e) =>
              live = live.updated(p.path, e)
            case None =>
              live = live - p.path
        }
      var i = 0
      while i < all.size do
        val cs  = all(i)
        val key = keyOf(cs)
        advance(cs)
        val recorded = exportsByFirst.get(key)
        val served   = groups.get(cs.tx.txId)
        if recorded.isDefined || served.isDefined then
          // A group recorded by sync, or served to this clone before
          flush()
          val group = Vector.newBuilder[Changeset]
          group += cs
          def isLast(x: Changeset): Boolean =
            recorded.exists(r => (r.version.get, r.txOrdinal.get) == keyOf(x)) ||
              served.contains(x.tx.txId)
          var last = cs
          while !isLast(last) && i + 1 < all.size do
            i += 1
            last = all(i)
            advance(last)
            group += last
          val g      = group.result()
          val second = recorded
            .flatMap(_ => importMerge(last))
            .filterNot(x => from.contains(x.mark))
          val title = second.map(_ => last.message.getOrElse(s"Merge ${recorded.get.ref}"))
          val m     = emitGroup(g, second, title, recorded)
          recorded.foreach(r => shaMarks(GitSha(r.sha)) = m)
        else
          val trailer = cs.message.flatMap(GitTrailers.gitCommit).filter(imports.contains)
          trailer match
            case Some(sha) =>
              // A changeset imported from git: the commit it came from
              flush()
              val m = emitImport(cs, sha, imports(sha), from, live)
              from = Some(m)
            case None =>
              val changed = changes.contains(key)
              importMerge(cs).filterNot(x => from.contains(x.mark)) match
                case Some(x)
                    if merged.contains(key) ||
                      (pending.isEmpty && x.chain.same(cs.merge.get.seq, live)) =>
                  // main holds the imported commit's tree: the commit is its export
                  pending = Vector.empty
                  from = Some(x.mark)
                case Some(x) =>
                  pending :+= cs
                  emitGroup(pending, Some(x), Some(cs.message.getOrElse("Merge")), None)
                  pending = Vector.empty
                case None if changed =>
                  pending :+= cs
                  if cs.message.isDefined then
                    flush()
                case None =>
        end if
        i += 1
      end while
      flush()
      // git reads the pointers only after the walk, so their content is on the server by then
      if uploads.nonEmpty then
        lfs.foreach(_.upload(uploads.toSeq))
      Walk(commands.result(), from, head, emitted.result())

    end run

    private def flush(): Unit =
      if pending.nonEmpty then
        emitGroup(pending, None, None, None)
        pending = Vector.empty

    private def emitGroup(
        group: Seq[Changeset],
        second: Option[ImportMerge],
        title: Option[String],
        recorded: Option[Row]
    ): Int =
      val last                        = group.last
      val (author0, committer0, msg0) = GitSync.exportFields(
        group,
        title,
        databaseId,
        owner(last.seq),
        options
      )
      val author    = recorded.filter(_.author.nonEmpty).map(r => GitIdent.parse(r.author))
      val committer = recorded.filter(_.committer.nonEmpty).map(r => GitIdent.parse(r.committer))
      val m         = write(
        s"tx:${group.head.tx.txId}:${last.tx.txId}",
        last.seq,
        live,
        author.getOrElse(author0),
        committer.getOrElse(committer0),
        msg0,
        from,
        second.map(_.mark),
        // What sync takes from the merged commit as it is
        p =>
          second
            .filter(x => x.paths(p) && isSame(live.get(p), states(x.mark).get(p)))
            .map(x => states(x.mark))
      )
      from = Some(m)
      m

    end emitGroup

    private def emitImport(
        cs: Changeset,
        sha: GitSha,
        row: Row,
        parent: Option[Int],
        tree: Map[String, WorkspaceEntry]
    ): Int =
      val m = write(
        s"git:${sha.hex}",
        cs.seq,
        tree,
        GitIdent.parse(row.author),
        GitIdent.parse(row.committer),
        originalMessage(cs.message.getOrElse(""), sha),
        parent,
        None,
        _ => Some(tree)
      )
      shaMarks(sha) = m
      m

    /**
      * Writes a commit of `tree` on `parent` (and `second`), unless git has it: returns its mark.
      * `imported` gives the tree of the git commit whose form a path has, None for the workspace's
      * own files
      */
    private def write(
        identity: String,
        seq: Long,
        tree: Map[String, WorkspaceEntry],
        author: GitIdent,
        committer: GitIdent,
        message: String,
        parent: Option[Int],
        second: Option[Int],
        imported: String => Option[Map[String, WorkspaceEntry]]
    ): Int =
      val m =
        known.get(identity) match
          case Some(m) =>
            m
          case None =>
            val m = nextMark()
            if parent.isEmpty then
              // A root commit: a ref that exists already isn't its parent
              commands += GitStreamCommand.Reset(ref, None)
            val base = parent.flatMap(states.get)
            commands +=
              GitStreamCommand.Commit(
                ref,
                Some(m),
                None,
                Some(author),
                committer,
                message,
                parent.map(GitCommitRef.Mark(_)),
                second.map(GitCommitRef.Mark(_)).toSeq,
                diff(base, tree, parent.isEmpty, imported)
              )
            known(identity) = m
            emitted += Emitted(m, identity, w.branch, seq)
            m
      states(m) = tree
      m

    end write

    // The changes from `base` (unknown: every file anew) to `tree`, by path
    private def diff(
        base: Option[Map[String, WorkspaceEntry]],
        tree: Map[String, WorkspaceEntry],
        root: Boolean,
        imported: String => Option[Map[String, WorkspaceEntry]]
    ): Seq[GitFileChange] =
      val old     = base.getOrElse(Map.empty)
      val deletes =
        if base.isEmpty && !root then
          Seq(GitFileChange.DeleteAll)
        else
          old.keys.filterNot(tree.contains).toSeq.sorted.map(GitFileChange.Delete(_))
      val puts = tree
        .toSeq
        .sortBy(_._1)
        .collect {
          case (p, e) if !isSame(old.get(p), Some(e)) =>
            (p, e)
        }
        .flatMap { (p, e) =>
          val from = imported(p)
          exportAs(p, e, from.getOrElse(tree), from.isDefined) match
            case GitSync.ExportAs.Content =>
              Some(GitFileChange.Modify(GitSync.modeOf(e), GitDataRef.Inline(w.readEntry(e)), p))
            case GitSync.ExportAs.Pointer(ptr) =>
              uploads.getOrElseUpdate(ptr, () => w.readEntry(e))
              Some(GitFileChange.Modify(GitSync.modeOf(e), GitDataRef.Inline(ptr.toBytes), p))
            case GitSync.ExportAs.Skipped(why) =>
              warn(s"Skipped ${why}")
              None
        }
      deletes ++ puts

    end diff

    private def isSame(a: Option[WorkspaceEntry], b: Option[WorkspaceEntry]): Boolean =
      a.map(LogWorkspaces.keyOf) == b.map(LogWorkspaces.keyOf)

    private def exportAs(
        path: String,
        e: WorkspaceEntry,
        tree: Map[String, WorkspaceEntry],
        imported: Boolean
    ): GitSync.ExportAs =
      def attributes(p: String): Option[String] = tree
        .get(p)
        .map(a => attributeTexts.getOrElseUpdate(a.sha256, Encoding.utf8(w.readEntry(a))))
      if !imported then
        GitSync.exportAs(path, e, attributes, lfs.isDefined, noLfs, options)
      else if lfs.isDefined && GitAttributes.isLfs(path, attributes) then
        GitSync.ExportAs.Pointer(GitLfsPointer(e.sha256, e.bytes))
      else
        GitSync.ExportAs.Content

    // ---- Imports from git that sync merged ----

    // The branches that took imports, by id, with their imports in order
    private val importBranches = mutable.Map.empty[String, Option[ImportChain]]

    private def chainOf(branchId: String): Option[ImportChain] = importBranches.getOrElseUpdate(
      branchId,
      c.branches
        .find(_.id == branchId)
        .flatMap { b =>
          val x    = open(b.name)
          val xh   = x.catalog.head
          val rows = importRows(GitSync.readRows(x, syncKey, xh))
          Option.when(rows.nonEmpty)(ImportChain(x, rows))
        }
    )

    // New imports of `chain` that a changeset merged: the mark of the last one, and the paths they
    // changed
    private class ImportMerge(val chain: ImportChain, val mark: Int, val paths: Set[String])

    /**
      * The new imports that `cs` merges from a branch that takes them from git, written on demand
      */
    private def importMerge(cs: Changeset): Option[ImportMerge] = cs
      .merge
      .flatMap { m =>
        chainOf(m.branch).flatMap { x =>
          val before  = GitSync.mergedBefore(c, cs.seq, m.branch)
          val imports = x.between(before, m.seq)
          imports
            .lastOption
            .map(i => ImportMerge(x, ensure(x, i.sha), imports.flatMap(_.paths).toSet))
        }
      }

    private case class Imported(
        changeset: Changeset,
        sha: GitSha,
        row: Row,
        tree: Map[String, WorkspaceEntry],
        paths: Seq[String]
    )

    private class ImportChain(val x: LogWarehouse, rows: Map[GitSha, Row]):
      private val id                    = x.workspaceIdAt(workspace, x.catalog.head).getOrElse(wsId)
      val imports: IndexedSeq[Imported] =
        val xc    = x.catalog
        val start = id.seq - 1
        val all   = LogChangesets.read(xc, start, xc.head)
        val ch = LogWorkspaces.txChanges(xc.at(start), id, all).groupBy(p => keyOf(p.changeset.get))
        var tree = Map.empty[String, WorkspaceEntry]
        all
          .flatMap { cs =>
            val changed = ch.getOrElse(keyOf(cs), Nil)
            changed.foreach { p =>
              tree = p.neu.fold(tree - p.path)(e => tree.updated(p.path, e))
            }
            cs.message
              .flatMap(GitTrailers.gitCommit)
              .filter(rows.contains)
              .map(sha => Imported(cs, sha, rows(sha), tree, changed.map(_.path)))
          }
          .toIndexedSeq

      /** The imports after version `after`, up to `seq` */
      def between(after: Long, seq: Long): Seq[Imported] = imports.filter(i =>
        i.changeset.seq > after && i.changeset.seq <= seq
      )

      // Whether `tree` is what the branch held at its last import up to version `seq`
      def same(seq: Long, tree: Map[String, WorkspaceEntry]): Boolean = imports
        .takeWhile(_.changeset.seq <= seq)
        .lastOption
        .exists(i => keys(i.tree) == keys(tree))

    end ImportChain

    private def keys(t: Map[String, WorkspaceEntry]) = t.map((p, e) => p -> (e.sha256, e.mode))

    // Writes the imports of `x` up to `sha` that the stream lacks, each on the parent whose id
    // reproduces the recorded one; returns the mark of `sha`
    private def ensure(x: ImportChain, sha: GitSha): Int =
      shaMarks.get(sha) match
        case Some(m) =>
          m
        case None =>
          val upTo = x.imports.indexWhere(_.sha == sha)
          var prev = Option.empty[GitSha]
          x.imports
            .take(upTo + 1)
            .foreach { i =>
              if !shaMarks.contains(i.sha) then
                val (parent, tree) = parentOf(i, prev)
                emitImport(i.changeset, i.sha, i.row, parent, tree)
              prev = Some(i.sha)
            }
          shaMarks(sha)

    /**
      * The mark of the commit among those written so far that is the parent of import `i`, or else
      * the import before it, and the tree of `i`. The branch may hold changes of main that the
      * remote didn't have when it got the commit, so the tree is its parent's with the paths that
      * the commit changed
      */
    private def parentOf(
        i: Imported,
        prev: Option[GitSha]
    ): (Option[Int], Map[String, WorkspaceEntry]) =
      val message   = originalMessage(i.changeset.message.getOrElse(""), i.sha)
      val author    = GitIdent.parse(i.row.author)
      val committer = GitIdent.parse(i.row.committer)
      def isChildOf(parent: Option[GitSha], tree: GitSha): Boolean =
        GitObjects.commitSha(GitCommit(tree, parent.toSeq, author, committer, message)) == i.sha
      def treeOn(parent: GitSha): Map[String, WorkspaceEntry] =
        i.paths
          .foldLeft(states(shaMarks(parent)))((t, p) =>
            i.tree.get(p).fold(t - p)(e => t.updated(p, e))
          )
      // What the remote's branch was at: the import before, or what main exported last
      val exported = from.flatMap(m => shaMarks.find(_._2 == m).map(_._1))
      (prev ++ exported)
        .find(p => isChildOf(Some(p), treeShaOf(treeOn(p))))
        .map(p => (shaMarks.get(p), treeOn(p)))
        .getOrElse {
          val t          = treeShaOf(i.tree)
          val candidates = shaMarks.keys.toSeq.map(Some(_)) :+ None
          candidates.find(isChildOf(_, t)) match
            case Some(p) =>
              (p.map(shaMarks), i.tree)
            case None =>
              // Signed, or a merge, which can't be written again as it was
              (prev.flatMap(shaMarks.get), prev.fold(i.tree)(treeOn))
        }

    end parentOf

    // The id of `tree` as the walk exports it: LFS pointers in place of their files
    private def treeShaOf(tree: Map[String, WorkspaceEntry]): GitSha = GitObjects.buildTree(
      tree
        .toSeq
        .flatMap((p, e) =>
          exportAs(p, e, tree, imported = true) match
            case GitSync.ExportAs.Content =>
              Some(
                (
                  p,
                  GitSync.modeOf(e),
                  blobShas.getOrElseUpdate((e.sha256, false), GitObjects.blobSha(w.readEntry(e)))
                )
              )
            case GitSync.ExportAs.Pointer(ptr) =>
              Some(
                (
                  p,
                  GitSync.modeOf(e),
                  blobShas.getOrElseUpdate((e.sha256, true), GitObjects.blobSha(ptr.toBytes))
                )
              )
            case GitSync.ExportAs.Skipped(_) =>
              None
        )
    )

  end Walker

  /**
    * Applies commits pushed to branch `branch`: each becomes a changeset with a `Git-Commit`
    * trailer and a `$git` row, under `NoPathChangeSince(since)` on the whole workspace, so a
    * workspace change after `since` (the version the clone last fetched) fails it with
    * `COMMIT_CONFLICT`. `shaOf` names each commit's git id by its mark, `blobs` the blobs by mark.
    * A new branch forks from `fork` (branch and version). Returns the version of each commit, by
    * mark
    */
  def push(
      branch: String,
      commits: Seq[GitStreamCommand.Commit],
      blobs: collection.Map[Int, Array[Byte]],
      shaOf: Int => GitSha,
      since: Option[Long],
      fork: Option[(String, Long)],
      remoteName: String
  ): Seq[(Int, Long)] =
    checkPush(branch, commits)
    if !hasBranch(branch) then
      val (parent, at) = fork.getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"A new branch must start from a commit fetched from ${workspace}")
      )
      open(parent).catalog.createBranch(branch, Some(at))
    val w = open(branch)
    w.createSyncTable(syncKey, GitSync.schema)
    // The sync table is the import's compare-and-swap with other importers, and the workspace's
    // paths since the fetch the one with every other writer
    var tableBase = w.catalog.head
    var base      = since.getOrElse(tableBase)
    commits.map { c =>
      val sha                    = shaOf(c.mark.get)
      val (puts, deletes, skips) = GitSync.changesOf(
        w,
        workspace,
        c,
        blobs,
        s =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"git fast-export named blob ${s} without sending it"),
        GitSync.resolveLfs(lfs, c, noLfs)
      )
      skips
        .headOption
        .foreach(s =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Commit ${sha.abbreviated(10)} has ${s}, which a workspace can't hold")
        )
      val author = c.author.getOrElse(c.committer)
      val row    = Seq[Any](
        sha.hex,
        GitSync.Import,
        remoteName,
        branch,
        null,
        null,
        null,
        null,
        author.format,
        c.committer.format,
        ""
      )
      base = w.importChangeset(
        workspace,
        syncKey,
        puts,
        deletes,
        GitTrailers.withGitCommit(c.message, sha),
        s"${author.name} <${author.email}>",
        GitSync.schema,
        row,
        tableBase,
        Some(base)
      )
      tableBase = base
      c.mark.get -> base
    }

  end push

  /**
    * Fails with a clear message when `commits` can't go to `branch`: a name L-Store refuses, a
    * merge commit, or `main` of a workspace that takes changes only by merges
    */
  def checkPush(branch: String, commits: Seq[GitStreamCommand.Commit]): Unit =
    if !BranchName.matches(branch) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${branch} isn't an L-Store branch name ([a-z_][a-z0-9_]*): push to one that is"
        )
    commits
      .find(_.merges.nonEmpty)
      .foreach { _ =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException("a merge commit can't be pushed: rebase or squash the branch first")
      }
    if branch == LogBranches.Main && takesMergesOnly then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"main of workspace ${workspace} takes changes only by merges: " +
            "push a branch, then merge it"
        )

  private def takesMergesOnly: Boolean =
    val main = open(LogBranches.Main)
    val view = main.catalog.latest
    main
      .workspaceIdAt(workspace, view.seq)
      .flatMap(view.workspace)
      .exists(r => LogMerges.mainTakesMergesOnly(r.properties))

end GitHistory

object GitHistory:
  /** What a walk wrote: commands, the branch's tip, the head it read, and the new commits */
  case class Walk(
      commands: Seq[GitStreamCommand],
      tip: Option[Int],
      head: Long,
      emitted: Seq[Emitted]
  )

  /** A commit a walk wrote: its mark, identity, and the branch and version whose state it holds */
  case class Emitted(mark: Int, identity: String, branch: String, seq: Long)

  private val BranchName = "[a-z_][a-z0-9_]*".r

  private type Key = (Long, Long)

  private def keyOf(cs: Changeset): Key = (cs.seq, cs.ordinal.toLong)

  private def importRows(rows: Seq[GitSync.Row]): Map[GitSha, GitSync.Row] =
    rows.filter(_.direction == GitSync.Import).map(r => GitSha(r.sha) -> r).toMap

  /**
    * The message of the git commit that changeset message `message` came from: without its
    * `Git-Commit: <sha>` trailer, and without the blank line the trailer added before itself
    */
  def originalMessage(message: String, sha: GitSha): String =
    val line = s"${GitTrailers.GitCommitKey}: ${sha.hex}"
    val i    = message.lastIndexOf(line)
    if i < 0 then
      message
    else
      val before = message.substring(0, i)
      val after  = message.substring(i + line.length).stripPrefix("\n")
      if after.isEmpty && before.endsWith("\n\n") then
        before.dropRight(1)
      else
        before + after

end GitHistory
