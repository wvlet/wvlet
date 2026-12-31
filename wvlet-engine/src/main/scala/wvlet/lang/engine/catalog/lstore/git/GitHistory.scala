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
    * Whether branch `branch` imported a commit with a time zone that `git fast-import` refuses by
    * default, one over 14 hours, as broken old commits have
    */
  def hasUnusualZones(branch: String): Boolean =
    val w = open(branch)
    importRows(GitSync.readRows(w, syncKey, w.catalog.head))
      .values
      .flatMap(r => Seq(r.author, r.committer))
      .exists(i => BigInt(GitIdent.parse(i).tz.drop(1)) > 1400)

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
    // Exports are recorded on main
    private lazy val mainWarehouse = open(LogBranches.Main)
    private val wsId               = w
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
    // The commits that the walk passed, and the marks of those with a recorded id
    private val written  = mutable.Map.empty[Int, Written]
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
        taken =
          second.fold(Map.empty) { x =>
            // What sync takes from the merged commit as it is
            val theirs = written(x.mark)
            x.paths
              .iterator
              .filter(p => isSame(live.get(p), theirs.tree.get(p)))
              .map(p => p -> theirs.files.get(p))
              .toMap
          }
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
        imported = true
      )
      shaMarks(sha) = m
      m

    // A file as a commit has it: the content of `entry`, or an LFS pointer to it
    private case class GitFile(entry: WorkspaceEntry, isPointer: Boolean):
      def isSame(that: GitFile): Boolean =
        isPointer == that.isPointer && LogWorkspaces.keyOf(entry) == LogWorkspaces.keyOf(that.entry)

    // A commit that the walk passed: the workspace's files, and those that git has. git keeps the
    // last form of a file that a later commit skipped
    private case class Written(tree: Map[String, WorkspaceEntry], files: Map[String, GitFile])

    private object Written:
      val empty: Written = Written(Map.empty, Map.empty)

    /**
      * Writes a commit of `tree` on `parent` (and `second`), unless git has it: returns its mark.
      * An `imported` commit has every file, also a large one that LFS doesn't track. `taken` has
      * the files, by path, that a merge takes from `second`, None for one that `second` doesn't
      * have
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
        imported: Boolean = false,
        taken: Map[String, Option[GitFile]] = Map.empty
    ): Int =
      val base  = parent.fold(Written.empty)(written)
      val isNew = !known.contains(identity)
      val files = filesOf(
        base,
        tree,
        imported,
        taken,
        why =>
          if isNew then
            warn(s"Skipped ${why}")
      )
      val m = known.getOrElseUpdate(
        identity, {
          val m = nextMark()
          if parent.isEmpty then
            // A root commit: a ref that exists already isn't its parent
            commands += GitStreamCommand.Reset(ref, None)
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
              diff(base.files, files)
            )
          emitted += Emitted(m, identity, w.branch, seq)
          m
        }
      )
      written(m) = Written(tree, files)
      m

    end write

    // The files that a commit of `tree` on `base` has in git
    private def filesOf(
        base: Written,
        tree: Map[String, WorkspaceEntry],
        imported: Boolean,
        taken: Map[String, Option[GitFile]] = Map.empty,
        onSkip: String => Unit = _ => ()
    ): Map[String, GitFile] =
      val changed = tree
        .iterator
        .filterNot((p, e) => isSame(base.tree.get(p), Some(e)))
        .flatMap { (p, e) =>
          exportAs(p, e, tree, imported) match
            case GitSync.ExportAs.Content =>
              Some(p -> GitFile(e, false))
            case GitSync.ExportAs.Pointer(_) =>
              Some(p -> GitFile(e, true))
            case GitSync.ExportAs.Skipped(why) =>
              onSkip(why)
              None
        }
      // Updates of the base's map, which the maps of all commits share
      val own = (base.files -- base.files.keysIterator.filterNot(tree.contains)) ++ changed
      taken.foldLeft(own) { case (files, (p, file)) =>
        file.fold(files - p)(files.updated(p, _))
      }

    end filesOf

    private def diff(old: Map[String, GitFile], neu: Map[String, GitFile]): Seq[GitFileChange] =
      val deletes = old.keys.filterNot(neu.contains).toSeq.sorted.map(GitFileChange.Delete(_))
      val puts    = neu
        .toSeq
        .filterNot((p, f) => old.get(p).exists(_.isSame(f)))
        .sortBy(_._1)
        .map { (p, f) =>
          if f.isPointer then
            uploads.getOrElseUpdate(pointerOf(f.entry), () => w.readEntry(f.entry))
          GitFileChange.Modify(GitSync.modeOf(f.entry), GitDataRef.Inline(bytesOf(f)), p)
        }
      deletes ++ puts

    private def pointerOf(e: WorkspaceEntry): GitLfsPointer = GitLfsPointer(e.sha256, e.bytes)

    private def bytesOf(f: GitFile): Array[Byte] =
      if f.isPointer then
        pointerOf(f.entry).toBytes
      else
        w.readEntry(f.entry)

    private def treeShaOf(files: Map[String, GitFile]): GitSha = GitObjects.buildTree(
      files
        .toSeq
        .map((p, f) =>
          (
            p,
            GitSync.modeOf(f.entry),
            blobShas.getOrElseUpdate((f.entry.sha256, f.isPointer), GitObjects.blobSha(bytesOf(f)))
          )
        )
    )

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
        GitSync.ExportAs.Pointer(pointerOf(e))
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
                val (parent, tree) = parentOf(x, i, prev)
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
        x: ImportChain,
        i: Imported,
        prev: Option[GitSha]
    ): (Option[Int], Map[String, WorkspaceEntry]) =
      val message   = originalMessage(i.changeset.message.getOrElse(""), i.sha)
      val author    = GitIdent.parse(i.row.author)
      val committer = GitIdent.parse(i.row.committer)
      def isChildOf(parent: Option[GitSha], tree: GitSha): Boolean =
        GitObjects.commitSha(GitCommit(tree, parent.toSeq, author, committer, message)) == i.sha
      def treeOn(parent: Int): Map[String, WorkspaceEntry] =
        i.paths
          .foldLeft(written(parent).tree)((t, p) => i.tree.get(p).fold(t - p)(e => t.updated(p, e)))
      def isOn(parent: GitSha): Boolean =
        val m = shaMarks(parent)
        isChildOf(Some(parent), treeShaOf(filesOf(written(m), treeOn(m), imported = true)))
      // What the remote's branch was at: the import before, or what main had exported by then
      (prev.iterator ++ exportsAt(x, i))
        .find(isOn)
        .map(shaMarks)
        .map(m => (Some(m), treeOn(m)))
        .getOrElse {
          val t          = treeShaOf(filesOf(Written.empty, i.tree, imported = true))
          val candidates = shaMarks.keys.toSeq.map(Some(_)) :+ None
          candidates.find(isChildOf(_, t)) match
            case Some(p) =>
              (p.map(shaMarks), i.tree)
            case None =>
              // Signed, or a merge, which can't be written again as it was
              val m = prev.map(shaMarks)
              (m, m.fold(i.tree)(treeOn))
        }

    end parentOf

    // The commits of main that the remote may have had when import `i` came in, the likeliest first:
    // the last one that the sync table named in the version of main that the import branch had, then
    // the latest up to that version, as a round that stopped after its push records them later
    private def exportsAt(x: ImportChain, i: Imported): Iterator[GitSha] =
      def exports(at: Long, upTo: Long): Seq[GitSha] = GitSync
        .readRows(mainWarehouse, syncKey, at)
        .filter(r =>
          r.direction != GitSync.Import && r.remote == i.row.remote && r.ref == i.row.ref &&
            r.version.exists(_ <= upTo)
        )
        .sortBy(r => (r.version.get, r.txOrdinal.get))
        .reverse
        .map(r => GitSha(r.sha))
        .filter(shaMarks.contains)
      def exportedBy(v: Long): Option[GitSha] =
        try
          exports(v, v).headOption
        catch
          case e: WvletLangException if e.statusCode == StatusCode.VERSION_EXPIRED =>
            None
      LogMerges
        .clock(x.x.catalog, i.changeset.seq)
        .get(LogBranches.Main)
        .iterator
        .flatMap(v => exportedBy(v).iterator ++ exports(mainWarehouse.catalog.head, v).take(8))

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
