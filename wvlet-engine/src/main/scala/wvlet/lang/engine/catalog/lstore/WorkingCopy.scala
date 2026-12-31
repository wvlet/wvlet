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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.expr.Encoding
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.text.Diff3
import wvlet.lang.lstore.text.LineDiff
import wvlet.lang.lstore.text.TextLines
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.io.PermSet
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import java.nio.charset.StandardCharsets
import scala.collection.immutable.SortedMap
import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * A local folder that holds one version of a workspace branch plus local edits, synced with the
  * branch by [[commit]] (a commit plus a push) and [[pull]]. Its metadata is under `.wvlet/`:
  * `workspace.json` names the database and workspace, and `index.json`, replaced whole by each
  * update, the branch, the base version, its entries with what was last hashed of each local file,
  * and the paths a pull left in conflict
  */
class WorkingCopy private (
    val dir: IOPath,
    private var state: WorkingCopy.State,
    options: Option[String] => DatabaseStoreOptions
):
  import WorkingCopy.*

  private var (index: Index, conflicts: Seq[Conflict]) = readIndex(dir)

  // Replaces index.json with the state, index, and conflicts held now
  private def save(): Unit = writeIndex(dir, state, index, conflicts)

  // The thread holding the folder's lock through this instance, for reentrant calls
  private var owner = Option.empty[Thread]

  /**
    * Runs `body` holding the folder's lock (`.wvlet/lock`), after reading the metadata again, so a
    * mount daemon and commands in other threads and processes take turns and each sees the others'
    * updates
    */
  private[lstore] def locked[A](body: => A): A =
    if synchronized(owner.contains(Thread.currentThread())) then
      body
    else
      val release = acquire(dir / MetaFolder / "lock")
      synchronized {
        owner = Some(Thread.currentThread())
      }
      try
        reload()
        body
      finally
        synchronized {
          owner = None
        }
        release()

  // Reads the metadata another process may have replaced, keeping the profile given at open
  private def reload(): Unit =
    val before = state
    state = readState(dir).copy(profile = before.profile)
    val (i, c) = readIndex(dir)
    index = i
    conflicts = c
    if state.branch != before.branch then
      warehouse.useBranch(state.branch)

  // Refuses changes of a read-only mount
  private def checkWritable(): Unit =
    if state.readOnly then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${dir} is a read-only mount: its files can't be committed")

  private lazy val warehouse: LogWarehouse =
    val w =
      new LogWarehouse(state.database, LogWarehouse.open(state.database, options(state.profile)))
    if state.branch != LogBranches.Main then
      w.useBranch(state.branch)
    w

  /** The workspace this folder holds */
  def workspace: String = state.workspace

  /** The path of the database, as this folder was cloned from it */
  def database: String = state.database

  /** Whether this folder holds the workspace that `name` names, in any spelling */
  private[lstore] def holds(name: String): Boolean =
    name == state.workspace || warehouse.canonical(name) == warehouse.canonical(state.workspace)

  /** The branch this folder follows */
  def branch: String = state.branch

  /** The version the folder's unedited files equal */
  def base: Long = state.base

  /** Whether the folder is a read-only mount, whose files never commit */
  def isReadOnly: Boolean = state.readOnly

  /** Whether the folder is a read-only mount pinned to its version (`--at`, `--snapshot`) */
  def isPinned: Boolean = state.pinned

  /** The paths a pull left in conflict */
  def conflicted: Seq[Conflict] = conflicts

  // The workspace's catalog, checked to still be the branch and workspace this folder recorded
  private def catalog: LogCatalog =
    val c = warehouse.catalog
    if c.branchId != state.branchId then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Branch ${state.branch} was dropped and created again since this folder was cloned; " +
            "clone it again"
        )
    c

  private def checkWorkspace(seq: Long): Unit =
    if !warehouse.workspaceIdAt(state.workspace, seq).contains(state.workspaceId) then
      throw StatusCode
        .TABLE_NOT_FOUND
        .newException(
          s"Workspace ${state.workspace} was dropped or replaced on branch ${state.branch}; " +
            "clone it again"
        )

  // ---- Local files ----

  /** The rules of the folder's `.wvletignore`, if any */
  private def ignore: WvletIgnore =
    val f = dir / WvletIgnore.FileName
    if FileSystem.isFile(f) then
      WvletIgnore.parse(FileSystem.readString(f))
    else
      WvletIgnore.empty

  /** Every local file a workspace path can name, except untracked ignored ones */
  private def scan(): SortedMap[String, LocalFile] =
    val rules                                 = ignore
    val out                                   = SortedMap.newBuilder[String, LocalFile]
    def tracked(path: String): Boolean        = index.entries.contains(path)
    def trackedUnder(folder: String): Boolean =
      val prefix = s"${folder}/"
      index.entries.rangeFrom(prefix).headOption.exists(_._1.startsWith(prefix))
    var level = Seq(dir -> "")
    while level.nonEmpty do
      val children = LogCatalog
        .parallelCalls(level.size) { i =>
          val (folder, rel) = level(i)
          FileSystem
            .listInfo(folder)
            .map { info =>
              val name = info.path.fileName
              val path =
                if rel.isEmpty then
                  name
                else
                  s"${rel}/${name}"
              info -> path
            }
        }
        .flatten
        .filterNot((_, path) => isReserved(path))
      val next = Seq.newBuilder[(IOPath, String)]
      children.foreach { (info, path) =>
        if info.isSymbolicLink then
          ()
        else if info.isDirectory then
          if !(rules.ignores(path, isFolder = true) && !trackedUnder(path)) then
            next += info.path -> path
        else if info.isFile && (tracked(path) || !rules.ignores(path, isFolder = false)) then
          out += path ->
            LocalFile(
              info.size,
              info.lastModified.map(_.toEpochMilli),
              info.permissions.map(_.ownerExecute)
            )
      }
      level = next.result()
    end while
    out.result()

  end scan

  /**
    * The local state of each file: its SHA-256 and mode. A file keeps the hash the index recorded
    * while its size and mtime match and it was hashed more than [[RacyMillis]] after its mtime;
    * others are hashed, and the index records them
    */
  private def localState(): SortedMap[String, LocalState] =
    val files                                            = scan()
    def cached(path: String, f: LocalFile): Option[Stat] = index
      .entries
      .get(path)
      .flatMap(_.stat)
      .filter(s =>
        s.size == f.size && f.mtime.contains(s.mtime) && s.hashedAt - s.mtime > RacyMillis
      )
    val stale  = files.filter((p, f) => cached(p, f).isEmpty).keys.toIndexedSeq
    val chunks = stale.grouped(ScanChunk).toIndexedSeq
    val hashed =
      LogCatalog
        .parallelCalls(chunks.size)(i =>
          chunks(i).map { p =>
            val at = System.currentTimeMillis()
            p -> (Encoding.sha256(FileSystem.readBytes(dir / p)), at)
          }
        )
        .flatten
        .toMap
    hashed.foreach { case (p, (sha, at)) =>
      index.entries.get(p).foreach(e => index = index.record(p, e, files(p), sha, at))
    }
    val refreshed = hashed.nonEmpty
    val state     = files.map { (path, f) =>
      val (sha, hashedAt) = cached(path, f).map(s => (s.sha256, s.hashedAt)).getOrElse(hashed(path))
      val mode            =
        f.executable match
          case Some(true) =>
            WorkspaceEntry.ExecutableMode
          case Some(false) =>
            WorkspaceEntry.FileMode
          case None =>
            index.entries.get(path).map(_.mode).getOrElse(WorkspaceEntry.FileMode)
      path -> LocalState(sha, mode, f, hashedAt)
    }
    val names     = LocalNames(dir)
    val unfetched = index
      .entries
      .collect {
        case (p, e)
            if e.lazyFile && !state.contains(p) &&
              (!FileSystem.exists(dir / p) || names.hasOther(p)) =>
          p -> LocalState(e.sha256, e.mode, LocalFile(0L, None, None), 0L, unfetched = true)
      }
    if refreshed then
      save()
    state ++ unfetched

  end localState

  // The changes of `local` against the base, in path order
  private def changesOf(local: SortedMap[String, LocalState]): Seq[Change] =
    (index.entries.keySet ++ local.keySet)
      .toSeq
      .sorted
      .flatMap { p =>
        (index.entries.get(p), local.get(p)) match
          case (Some(_), None) =>
            Some(Change(p, ChangeKind.Deleted))
          case (None, Some(_)) =>
            Some(Change(p, ChangeKind.Added))
          case (Some(b), Some(l)) if b.sha256 != l.sha256 || b.mode != l.mode =>
            Some(Change(p, ChangeKind.Modified))
          case _ =>
            None
      }

  /** The local changes against the base version, and the paths in conflict */
  def status(): Status = locked {
    statusLocked()
  }

  private def statusLocked(): Status =
    val local = localState()
    Status(
      state.branch,
      state.base,
      changesOf(local),
      conflicts,
      local
        .collect {
          case (p, s) if s.unfetched =>
            p
        }
        .toSeq
    )

  /**
    * A unified diff of each changed text file against the base version, for the paths given (all
    * without), and a line saying binary files differ for others
    */
  def diff(paths: Seq[String] = Nil): String = locked {
    diffLocked(paths)
  }

  private def diffLocked(paths: Seq[String]): String =
    val local = localState()
    val view  = catalog.at(state.base)
    val out   = StringBuilder()
    changesOf(local)
      .filter(c =>
        paths.isEmpty ||
          paths.exists(p => c.path == p || c.path.startsWith(s"${p.stripSuffix("/")}/"))
      )
      .foreach { c =>
        val before = view.entry(state.workspaceId, c.path)
        val old    = before.map(warehouse.readEntry).getOrElse(Array.emptyByteArray)
        val neu    =
          if c.kind == ChangeKind.Deleted then
            Array.emptyByteArray
          else
            FileSystem.readBytes(dir / c.path)
        val contentType = before.flatMap(_.contentType).orElse(LogWorkspaces.contentTypeOf(c.path))
        val aName       =
          if c.kind == ChangeKind.Added then
            "/dev/null"
          else
            s"a/${c.path}"
        val bName =
          if c.kind == ChangeKind.Deleted then
            "/dev/null"
          else
            s"b/${c.path}"
        out ++= s"diff --wvlet a/${c.path} b/${c.path}\n"
        local
          .get(c.path)
          .filter(l => before.exists(_.mode != l.mode))
          .foreach(l => out ++= s"old mode ${before.get.mode}\nnew mode ${l.mode}\n")
        if TextLines.isText(contentType, old) && TextLines.isText(contentType, neu) then
          out ++=
            LineDiff.unified(
              TextLines.split(String(old, StandardCharsets.UTF_8)),
              TextLines.split(String(neu, StandardCharsets.UTF_8)),
              aName,
              bName
            )
        else if !java.util.Arrays.equals(old, neu) then
          out ++= s"Binary files ${aName} and ${bName} differ\n"
      }
    out.result()

  end diffLocked

  // ---- Syncing with the branch ----

  /**
    * Commits the local changes as one commit on the branch, with `message`, under
    * `NoPathChangeSince(base)` on each changed path, then brings the paths other writers changed
    * since the base into the folder, so the folder equals the new version. Fails with
    * `COMMIT_CONFLICT` when another writer changed one of the paths: [[pull]] first
    */
  def commit(message: Option[String]): CommitResult = locked {
    tryCommit(message, retry = true) match
      case Right(r) =>
        r
      case Left(real) =>
        throw StatusCode
          .COMMIT_CONFLICT
          .newException(
            s"Branch ${state.branch} changed ${real.mkString(", ")} after version ${state
                .base}: run wvlet workspace pull, then commit again"
          )
  }

  /**
    * Commits the local changes as [[commit]] does, as a checkpoint (no message unless given), but
    * never merges: when another writer changed some of the paths, their local versions go to a new
    * branch `<branch>_conflict_<n>` forked from the base, those paths are parked (kept as they are,
    * left out of checkpoints, and listed as conflicts until [[resolve]]d), and the other changes
    * commit. With `resolver`, the conflict branch is then merged into the folder's branch with it
    * ([[LogWarehouse.resolveWith]]), and the paths it settles are brought into the folder
    */
  def checkpoint(message: Option[String] = None, resolver: Option[String] = None): Checkpoint =
    locked {
      checkWritable()
      val before = conflicts
      var result = Option.empty[CommitResult]
      var rounds = 0
      while result.isEmpty do
        rounds += 1
        tryCommit(message, retry = true, parks = true) match
          case Right(r) =>
            result = Some(r)
          case Left(_) if rounds > 3 =>
            throw StatusCode
              .COMMIT_CONFLICT
              .newException(s"Branch ${state.branch} keeps changing: checkpoint again later")
          case Left(real) =>
            park(real, message, state.base)
      val parked  = conflicts.filterNot(before.contains)
      val settled = resolver
        .toSeq
        .flatMap(cmd => parked.flatMap(_.branch).distinct.flatMap(settle(_, cmd)))
      Checkpoint(result.get, parked.filterNot(c => settled.contains(c.path)), settled)
    }

  // Commits the local changes but parked paths; Left gives the paths another writer changed.
  // `parks` tells what becomes of a file that was edited meanwhile and changed on the branch: it is
  // parked, or merged
  private def tryCommit(
      message: Option[String],
      retry: Boolean,
      parks: Boolean = false
  ): Either[Seq[String], CommitResult] =
    checkWritable()
    val open = conflicts.filter(_.reason != ConflictReason.Parked)
    if open.nonEmpty then
      throw StatusCode
        .COMMIT_CONFLICT
        .newException(
          s"Resolve the conflicts first (wvlet workspace resolve): ${open
              .map(_.path)
              .mkString(", ")}"
        )
    val local   = localState()
    val changes = changesOf(local).filterNot(c => parkedPaths(c.path))
    def moveTo(target: CatalogView, local: SortedMap[String, LocalState]): UpdateResult =
      val base = state.base
      val r    = update(target, local, parks = parks)
      val late = conflicts.filter(c => c.reason == ConflictReason.Parked && c.branch.isEmpty)
      if parks && late.nonEmpty then
        park(late.map(_.path), message, base)
      r
    if changes.isEmpty then
      Right(CommitResult(None, Nil, Nil))
    else
      checkWorkspace(catalog.head)
      val baseView      = catalog.at(state.base)
      val (puts, reads) = uploadsOf(changes, local, baseView)
      val deletes       = changes.filter(_.kind == ChangeKind.Deleted).map(_.path)
      val seq           =
        try
          Right(
            warehouse.commitPaths(
              state.workspace,
              state.workspaceId,
              state.base,
              puts,
              deletes,
              message
            )
          )
        catch
          case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
            val head    = catalog.latest
            val changed = changes.map(_.path).toSet
            val moved   = LogWorkspaces
              .netChanges(catalog, state.workspaceId, state.base, head.seq)
              .map(_.path)
              .filter(changed)
            // A path whose head equals the local file (this folder's own commit, landed before a
            // crash) isn't a conflict, nor one whose content didn't change (a repack): the diff
            // leaves the latter out. Then the folder moves to the head and commits again
            val real = moved.filterNot(p =>
              head.entry(state.workspaceId, p).map(t => (t.sha256, t.mode)) ==
                local.get(p).map(l => (l.sha256, l.mode))
            )
            if real.nonEmpty then
              Left(real)
            else if retry && head.seq > state.base then
              moveTo(head, local)
              Left(Nil)
            else
              throw e
      seq match
        case Left(Nil) =>
          tryCommit(message, retry = false, parks)
        case Left(real) =>
          Left(real)
        case Right(v) =>
          // What we uploaded is what we hashed, whatever the file holds now
          val committed =
            local ++
              puts.map((u, sha) =>
                u.path -> local(u.path).copy(sha256 = sha, hashedAt = reads(u.path))
              )
          val r = moveTo(catalog.at(v), committed)
          Right(
            CommitResult(
              Some(v),
              changes,
              r.updated,
              r.merged,
              r.conflicts.filter(_.reason != ConflictReason.Parked)
            )
          )
    end if

  end tryCommit

  // The upload of each changed file, with its SHA-256 as read, and when it was read
  private def uploadsOf(
      changes: Seq[Change],
      local: SortedMap[String, LocalState],
      baseView: CatalogView
  ): (Seq[(LogWorkspaces.Upload, String)], Map[String, Long]) =
    val readAt = mutable.Map.empty[String, Long]
    val puts   = changes
      .filter(_.kind != ChangeKind.Deleted)
      .map { c =>
        readAt(c.path) = System.currentTimeMillis()
        val bytes = FileSystem.readBytes(dir / c.path)
        val prev  = baseView.entry(state.workspaceId, c.path)
        (
          LogWorkspaces.Upload(
            c.path,
            bytes,
            prev.flatMap(_.contentType),
            local(c.path).mode,
            prev.map(_.metadata).getOrElse(Nil)
          ),
          Encoding.sha256(bytes)
        )
      }
    (puts, readAt.toMap)

  private def parkedPaths: Set[String] =
    conflicts.filter(_.reason == ConflictReason.Parked).map(_.path).toSet

  // Commits the local versions of `paths` to a new branch forked from version `base`, and parks them
  private def park(paths: Seq[String], message: Option[String], base: Long): Unit =
    val local    = localState()
    val baseView = catalog.at(base)
    val changes  = paths
      .sorted
      .map { p =>
        Change(
          p,
          if local.contains(p) then
            ChangeKind.Modified
          else
            ChangeKind.Deleted
        )
      }
    val name =
      Iterator
        .from(1)
        .map(n => s"${state.branch}_conflict_${n}")
        .find(n => !catalog.branches.exists(_.name == n))
        .get
    catalog.createBranch(name, Some(base))
    val side =
      new LogWarehouse(state.database, LogWarehouse.open(state.database, options(state.profile)))
    side.useBranch(name)
    val (puts, _) = uploadsOf(changes, local, baseView)
    side.commitPaths(
      state.workspace,
      state.workspaceId,
      base,
      puts,
      changes.filter(_.kind == ChangeKind.Deleted).map(_.path),
      Some(
        message.getOrElse(
          s"Checkpoint of ${state.branch} that conflicted at ${changes.map(_.path).mkString(", ")}"
        )
      )
    )
    val found = changes.map(c => Conflict(c.path, ConflictReason.Parked, Some(name)))
    conflicts = (conflicts.filterNot(c => paths.contains(c.path)) ++ found).sortBy(_.path)
    save()

  end park

  // Merges conflict branch `name` into the folder's branch with resolver `cmd`, and brings each
  // parked path it settled into the folder when the local file is still what was parked
  private def settle(name: String, cmd: String): Seq[String] =
    val paths             = conflicts.filter(_.branch.contains(name)).map(_.path)
    def hashOf(p: String) = bytesNow(p).map(Encoding.sha256)
    val parkedAt          = paths.map(p => p -> hashOf(p)).toMap
    val merged            =
      warehouse.mergeBranch(name, None, Some(s"Merge ${name}")) match
        case x: StagedMerges.Outcome.Conflicts =>
          // By its id: earlier checkpoints may have left other merges open
          warehouse.resolveWith(cmd, None, Some(x.id)).isInstanceOf[StagedMerges.Outcome.Merged]
        case _ =>
          true
    if !merged then
      Nil
    else
      conflicts = conflicts.filterNot(c => c.branch.contains(name))
      val head = catalog.latest
      paths.foreach { p =>
        val merged = head.entry(state.workspaceId, p).map(e => (warehouse.readEntry(e), e.mode))
        // Compared after the download, during which an editor may save the file
        if hashOf(p) == parkedAt(p) then
          merged match
            case Some((bytes, mode)) =>
              writeFile(p, bytes, mode)
            case None =>
              deleteFile(p)
      }
      update(head, localState())
      paths

  end settle

  /**
    * Brings the branch's changes since the base into the folder: a path changed on one side takes
    * that side; a text file changed on both merges by lines ([[Diff3]]), with conflict markers
    * where the changes overlap; anything else changed on both sides keeps the local version and is
    * a conflict that [[resolve]] clears
    */
  def pull(): UpdateResult = locked {
    if state.pinned then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${dir} is mounted at a fixed version, which never moves")
    if conflicts.exists(_.reason != ConflictReason.Parked) then
      throw StatusCode
        .COMMIT_CONFLICT
        .newException(
          s"Resolve the conflicts first (wvlet workspace resolve): ${conflicts
              .map(_.path)
              .mkString(", ")}"
        )
    val head = catalog.head
    checkWorkspace(head)
    update(catalog.at(head), localState())
  }

  /**
    * Switches the folder to the latest version of branch `name`; refused while the folder has local
    * changes or conflicts
    */
  def checkout(name: String): UpdateResult = locked {
    checkWritable()
    checkoutLocked(name)
  }

  private def checkoutLocked(name: String): UpdateResult =
    val local   = localState()
    val pending = changesOf(local)
    if pending.nonEmpty || conflicts.nonEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Commit or undo the local changes before switching branches: ${(
              pending.map(_.path) ++ conflicts.map(_.path)
            ).distinct.mkString(", ")}"
        )
    val previous = state.branch
    val base     = baseEntries
    warehouse.useBranch(name)
    val c    = warehouse.catalog
    val head = c.head
    val id   = warehouse
      .workspaceIdAt(state.workspace, head)
      .getOrElse {
        warehouse.useBranch(previous)
        throw StatusCode
          .TABLE_NOT_FOUND
          .newException(s"Branch ${name} has no workspace ${state.workspace}")
      }
    state = state.copy(branch = name, branchId = c.branchId, workspaceId = id)
    update(c.at(head), local, base)

  /**
    * Starts branch `name` at the folder's base version and switches the folder to it, keeping local
    * changes and conflicts, so the next commit goes to the new branch
    */
  def startBranch(name: String): Unit = locked {
    checkWritable()
    startBranchLocked(name)
  }

  private def startBranchLocked(name: String): Unit =
    checkWorkspace(state.base)
    catalog.createBranch(name, Some(state.base))
    warehouse.useBranch(name)
    state = state.copy(branch = name, branchId = warehouse.catalog.branchId)
    save()

  /**
    * Merges branch `source` into the folder's branch as one commit, then pulls the result into the
    * folder; refused while a pull left conflicts. A merge whose paths conflict stages on the branch
    * ([[StagedMerges.merge]]) and leaves the folder as it is
    */
  def merge(source: String, message: Option[String]): (StagedMerges.Outcome, Option[UpdateResult]) =
    locked {
      checkWritable()
      mergeLocked(source, message)
    }

  private def mergeLocked(
      source: String,
      message: Option[String]
  ): (StagedMerges.Outcome, Option[UpdateResult]) =
    if conflicts.exists(_.reason != ConflictReason.Parked) then
      throw StatusCode
        .COMMIT_CONFLICT
        .newException(
          s"Resolve the conflicts first (wvlet workspace resolve): ${conflicts
              .map(_.path)
              .mkString(", ")}"
        )
    checkWorkspace(catalog.head)
    warehouse.mergeBranch(source, None, message) match
      case o: StagedMerges.Outcome.Merged =>
        val r =
          try
            pull()
          catch
            case e: WvletLangException =>
              throw e
                .statusCode
                .newException(
                  s"Merged ${source} into branch ${state.branch} at version ${o.version}, but " +
                    s"bringing it into the folder failed: ${e.getMessage}. Run wvlet workspace pull"
                )
        (o, Some(r))
      case o =>
        (o, None)

  /**
    * The commits of the folder's branch that changed its workspace, newest first, as in
    * [[LogWarehouse.workspaceLog]]; with `path`, only those that changed that file or folder
    */
  def log(path: Option[String]): MemTable =
    checkWorkspace(catalog.head)
    warehouse.workspaceLog(state.workspace, "log", path)

  /**
    * The lines of the text files matching `glob` at the branch's latest version, each with the
    * changeset that last changed it, as `blame(docs, glob)` reads them; local edits aren't included
    */
  def blame(glob: Option[String]): MemTable =
    val head = catalog.head
    checkWorkspace(head)
    warehouse.workspaceFiles(state.workspace, head, glob, "blame", Some("blame"))

  /**
    * Marks conflicts resolved: with `theirs`, the path takes the branch's version; otherwise the
    * local file is the resolution, refused while a text conflict still holds markers
    */
  def resolve(paths: Seq[String], theirs: Boolean = false): Unit = locked {
    checkWritable()
    resolveLocked(paths, theirs)
  }

  private def resolveLocked(paths: Seq[String], theirs: Boolean): Unit =
    val byPath                                         = conflicts.map(c => c.path -> c).toMap
    def branchEntry(p: String): Option[WorkspaceEntry] = catalog
      .at(state.base)
      .entry(state.workspaceId, p)
    // Deletions first: they may make room for a name that differs only in case
    val ordered =
      if theirs then
        paths.sortBy(branchEntry(_).nonEmpty)
      else
        paths
    ordered.foreach { p =>
      val c = byPath.getOrElse(
        p,
        throw StatusCode.INVALID_ARGUMENT.newException(s"No conflict at ${p}")
      )
      if theirs then
        val other = LocalNames(dir).hasOther(p)
        branchEntry(p) match
          case Some(_) if other =>
            throw caseClash(Seq(p))
          case Some(e) =>
            writeFile(p, warehouse.readEntry(e), e.mode)
          case None =>
            if !other then
              deleteFile(p)
      else if c.reason == ConflictReason.Text && FileSystem.isFile(dir / p) &&
        hasMarkers(FileSystem.readString(dir / p))
      then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"${p} still has conflict markers: edit them out, or resolve --theirs")
    }
    conflicts = conflicts.filterNot(c => paths.contains(c.path))
    save()

  end resolveLocked

  /**
    * Downloads the files a lazy clone left out that match one of `globs` (every one without), as of
    * the base version. Returns the paths written
    */
  def fetch(globs: Seq[String] = Nil): Seq[String] = locked {
    fetchLocked(globs)
  }

  private def fetchLocked(globs: Seq[String]): Seq[String] =
    val matchers = globs.map(LogWorkspaces.glob)
    val wanted   =
      localState()
        .collect {
          case (p, s) if s.unfetched && (matchers.isEmpty || matchers.exists(_(p))) =>
            p
        }
        .toSeq
    fetchPaths(wanted)

  // Writes the base version's files at `paths`, one object at a time; returns the paths written
  private def fetchPaths(paths: Seq[String]): Seq[String] =
    if paths.isEmpty then
      Nil
    else
      val view = catalog.at(state.base)
      checkWorkspace(view.seq)
      CatalogExpiry.checkRetained(catalog, Some(state.workspaceId), state.base, state.workspace)
      val found   = paths.flatMap(p => view.entry(state.workspaceId, p).map(p -> _))
      val written = mutable.Set.empty[String]
      val clashes = mutable.ArrayBuffer.empty[String]
      val names   = LocalNames(dir)
      found
        .groupBy(_._2.objectPath)
        .foreach { (_, group) =>
          val bytes = warehouse.readEntries(group.map(_._2))
          group.foreach { (p, e) =>
            // A file that someone made here during the download stays, as a local change
            if names.hasOther(p) then
              clashes += p
            else if !FileSystem.exists(dir / p) then
              val at = System.currentTimeMillis()
              val f  = writeFile(p, bytes(e), e.mode)
              index = index.record(p, index.entries(p), f, e.sha256, at)
              names.add(p)
              written += p
          }
        }
      save()
      if clashes.nonEmpty then
        throw caseClash(clashes.toSeq.sorted)
      found.map(_._1).filter(written)

  /**
    * The bytes of the folder's file at `path`, fetched first when a lazy clone left it out: how
    * in-process readers read a lazily cloned folder
    */
  def read(path: String): Array[Byte] = locked {
    val f = dir / path
    if index.entries.get(path).exists(_.lazyFile) &&
      (!FileSystem.isFile(f) || LocalNames(dir).hasOther(path))
    then
      fetchPaths(Seq(path))
    if !FileSystem.isFile(f) then
      throw StatusCode.FILE_NOT_FOUND.newException(s"No file at ${path} in ${dir}")
    FileSystem.readBytes(f)
  }

  /**
    * Moves the folder from the base to `target` (a version of the branch this folder now follows),
    * with `local` the state of its files, then records `target` as the base. `base` gives the
    * entries of the old one. A file that was edited after `local` was read and changed in `target`
    * is merged, or with `parks`, left as it is under a parked conflict that has no branch yet
    */
  private def update(
      target: CatalogView,
      local: SortedMap[String, LocalState],
      base: String => Option[WorkspaceEntry] = baseEntries,
      parks: Boolean = false
  ): UpdateResult =
    val id     = state.workspaceId
    val theirs = SortedMap.from(target.entries(id).filterNot((p, _) => isReserved(p)))
    def key(sha: String, mode: String) = (sha, mode)
    val updated                        = Seq.newBuilder[String]
    val merged                         = Seq.newBuilder[String]
    val found                          = Seq.newBuilder[Conflict]
    // Paths whose local file is known to equal the target's entry, with when that was known
    val clean = mutable.Map.empty[String, (LocalFile, Long)]
    // Unfetched lazy paths, which stay lazy at the target's entry
    val stillLazy = mutable.Set.empty[String]
    val parked    = conflicts.filter(_.reason == ConflictReason.Parked)
    val paths     = (index.entries.keySet ++ theirs.keySet ++ local.keySet)
      .toSeq
      .sorted
      .filterNot(p => parked.exists(_.path == p))
    // Every read of the branch happens before the first write, so a failed one leaves the folder as
    // it was
    val deletes = mutable.ArrayBuffer.empty[String]
    val takes   = mutable.ArrayBuffer.empty[String]
    val merges  = mutable.ArrayBuffer.empty[(String, Option[Array[Byte]])]
    paths.foreach { p =>
      val b = index.entries.get(p).map(e => key(e.sha256, e.mode))
      val l = local.get(p).map(s => key(s.sha256, s.mode))
      val t = theirs.get(p).map(e => key(e.sha256, e.mode))
      if local.get(p).exists(_.unfetched) then
        if t.nonEmpty then
          stillLazy += p
      else if l == t then
        local.get(p).foreach(s => clean(p) = (s.file, s.hashedAt))
      else if b == t then
        ()
      else if l == b then
        theirs.get(p) match
          case None =>
            deletes += p
          case Some(e) if state.lazyFiles && isLarge(e) =>
            // A lazy clone leaves the branch's new large files out too
            if l.nonEmpty then
              deletes += p
            stillLazy += p
          case Some(_) =>
            takes += p
      else
        // Changed on both sides
        merges += p -> theirs.get(p).map(warehouse.readEntry)
      end if
    }
    // Read together, so each pack is fetched once
    val taken = warehouse.readEntries(takes.map(theirs).toSeq)
    // Merges the local file of `p`, as it is now, with the target's bytes. Its content and its mode
    // each take the side that changed them
    def merge(p: String, their: Option[Array[Byte]]): Unit =
      val (baseType, baseBytes) =
        try
          val e = base(p)
          (e.flatMap(_.contentType), e.map(warehouse.readEntry))
        catch
          case NonFatal(_) =>
            // An expired base merges as an addition on both sides
            (None, None)
      val contentType = theirs
        .get(p)
        .flatMap(_.contentType)
        .orElse(baseType)
        .orElse(LogWorkspaces.contentTypeOf(p))
      val b       = index.entries.get(p)
      val t       = theirs.get(p)
      val oursNow = bytesNow(p)
      val mode    =
        (local.get(p).map(_.mode), t.map(_.mode)) match
          case (Some(o), Some(t)) if b.exists(_.mode == o) =>
            t
          case (o, t) =>
            o.orElse(t).getOrElse(WorkspaceEntry.FileMode)
      val ourSha = oursNow.map(Encoding.sha256)
      (oursNow, their) match
        case (Some(o), Some(_))
            if ourSha == t.map(_.sha256) || t.map(_.sha256) == b.map(_.sha256) =>
          writeFile(p, o, mode)
          merged += p
        case (Some(_), Some(t)) if ourSha == b.map(_.sha256) =>
          writeFile(p, t, mode)
          merged += p
        case (Some(o), Some(t))
            if TextLines.isText(contentType, o) && TextLines.isText(contentType, t) &&
              baseBytes.forall(TextLines.isText(contentType, _)) =>
          val r = Diff3.merge(
            baseBytes.map(String(_, StandardCharsets.UTF_8)).getOrElse(""),
            String(o, StandardCharsets.UTF_8),
            String(t, StandardCharsets.UTF_8)
          )
          writeFile(p, r.text.getBytes(StandardCharsets.UTF_8), mode)
          merged += p
          if !r.isClean then
            found += Conflict(p, ConflictReason.Text)
        case (Some(_), Some(_)) =>
          found += Conflict(p, ConflictReason.Binary)
        case (None, None) =>
          updated += p
        case _ =>
          found += Conflict(p, ConflictReason.Deleted)
    end merge
    // Whether an editor saved or deleted `p` after `local` was scanned: uploads and downloads come
    // in between
    def editedSince(p: String): Boolean =
      bytesNow(p).map(Encoding.sha256) != local.get(p).map(_.sha256)
    // Deletions first, so a folder that replaces a file finds the file gone
    deletes.foreach { p =>
      if editedSince(p) && FileSystem.isFile(dir / p) then
        // The branch deleted it, or left it out of a lazy folder as a large file
        found +=
          Conflict(
            p,
            if parks then
              stillLazy -= p
              ConflictReason.Parked
            else if stillLazy.remove(p) then
              ConflictReason.Binary
            else
              ConflictReason.Deleted
          )
      else
        deleteFile(p)
        updated += p
    }
    val names = LocalNames(dir)
    takes.foreach { p =>
      val e = theirs(p)
      // A read-only folder commits nothing, so there the file can share the other name's folder
      if blocked(p, local) || !state.readOnly && names.hasOther(p) then
        found += Conflict(p, ConflictReason.Folder)
      else if editedSince(p) then
        if parks then
          found += Conflict(p, ConflictReason.Parked)
        else
          merge(p, Some(taken(e)))
      else
        val at = System.currentTimeMillis()
        clean(p) = (writeFile(p, taken(e), e.mode), at)
        names.add(p)
        updated += p
    }
    merges.foreach(merge(_, _))
    // The target's entries, with the local hash of each file that equals its entry
    val entries = theirs.map { (p, e) =>
      p ->
        IndexEntry(
          e.sha256,
          e.mode,
          clean.get(p).flatMap((f, at) => f.mtime.map(m => Stat(f.size, m, e.sha256, at))),
          stillLazy(p)
        )
    }
    index = Index(entries)
    state = state.copy(base = target.seq)
    conflicts = (found.result() ++ parked).sortBy(_.path)
    save()
    UpdateResult(target.seq, updated.result(), merged.result(), conflicts)

  end update

  // The entries of the base version, of the branch and workspace that the folder follows now
  private def baseEntries: String => Option[WorkspaceEntry] =
    val (c, version, id) = (catalog, state.base, state.workspaceId)
    lazy val view        = c.at(version)
    view.entry(id, _)

  // The bytes of the file at `p`, None without one
  private def bytesNow(p: String): Option[Array[Byte]] =
    Option.when(FileSystem.isFile(dir / p))(FileSystem.readBytes(dir / p))

  // Whether writing a file at `p` would replace a local folder, or needs one where a file is
  private def blocked(p: String, local: SortedMap[String, LocalState]): Boolean =
    val untracked = FileSystem.isFile(dir / p) && !local.contains(p)
    val parts     = p.split('/')
    untracked || FileSystem.isDirectory(dir / p) ||
    (1 until parts.length).exists(n => FileSystem.isFile(dir / parts.take(n).mkString("/")))

  // Writes a file of the folder, and returns its stat
  private def writeFile(p: String, bytes: Array[Byte], mode: String): LocalFile = writeLocal(
    dir,
    p,
    bytes,
    mode,
    state.readOnly
  )

  /** Gives every file of a read-only mount its write permission back, as an unmount does */
  def makeWritable(): Unit = index
    .entries
    .keys
    .foreach { p =>
      val f = dir / p
      if FileSystem.isFile(f) then
        setWritable(f, true)
    }

  private def caseClash(paths: Seq[String]) = StatusCode
    .INVALID_ARGUMENT
    .newException(
      s"${paths.mkString(
          ", "
        )} can't be written next to a name that differs only in case: rename " + "that one first"
    )

  private def deleteFile(p: String): Unit =
    FileSystem.deleteIfExists(dir / p)
    // Remove the folders the file leaves empty
    var parent = p.split('/').dropRight(1)
    while parent.nonEmpty &&
      FileSystem.list(dir / parent.mkString("/"), ListOptions(includeHidden = true)).isEmpty
    do
      FileSystem.delete(dir / parent.mkString("/"))
      parent = parent.dropRight(1)

end WorkingCopy

object WorkingCopy:
  /** The folder of a working copy's metadata */
  val MetaFolder = ".wvlet"

  // The local files one task stats while scanning
  private val ScanChunk = 512

  /** A file's hash is trusted from the index only when it was hashed this long after its mtime */
  val RacyMillis = 2000L

  /**
    * What a working copy follows: the database, workspace, branch, and base version; whether it is
    * a read-only mount, and whether that mount is pinned to its version (`--at`, `--snapshot`); and
    * whether it is a lazy clone, whose large files stay out until fetched
    */
  case class State(
      database: String,
      workspace: String,
      workspaceId: LogId,
      branch: String,
      branchId: String,
      base: Long,
      profile: Option[String] = None,
      readOnly: Boolean = false,
      pinned: Boolean = false,
      lazyFiles: Boolean = false
  )

  /** What was hashed of a local file: its size, mtime, SHA-256, and when it was hashed */
  case class Stat(size: Long, mtime: Long, sha256: String, hashedAt: Long)

  /**
    * A path of the base version: its entry's SHA-256 and mode, its local file's last hash, and
    * whether its file was left out by a lazy clone and not fetched yet
    */
  case class IndexEntry(sha256: String, mode: String, stat: Option[Stat], lazyFile: Boolean = false)

  /** The base version's paths */
  case class Index(entries: SortedMap[String, IndexEntry]):
    def record(path: String, e: IndexEntry, f: LocalFile, sha: String, at: Long): Index = Index(
      entries.updated(
        path,
        e.copy(stat = f.mtime.map(m => Stat(f.size, m, sha, at)), lazyFile = false)
      )
    )

  /** A local file's size, and its mtime and whether it is executable, where the platform says */
  case class LocalFile(size: Long, mtime: Option[Long], executable: Option[Boolean])

  // A local file's SHA-256, taken at `hashedAt` (or before), and mode. A lazy path not fetched yet
  // has no file and stands for its base entry (`unfetched`)
  private case class LocalState(
      sha256: String,
      mode: String,
      file: LocalFile,
      hashedAt: Long,
      unfetched: Boolean = false
  )

  /**
    * Whether a workspace path could land outside this working copy, or has a part that a file
    * system may take for a metadata folder of the working copy or of git. Such a path never syncs:
    * git runs the commands that `.git/config` names. As git does, this counts the spellings that
    * Windows and macOS take for the same name
    */
  def isReserved(path: String): Boolean =
    // IOPath takes a backslash for a separator, and `C:` for a drive, on every platform
    path.contains('\\') || path.lift(1).contains(':') || path.split('/').exists(isMetaName)

  private val MetaNames = Set(MetaFolder, ".git", "wvlet~1", "git~1")

  private def isMetaName(name: String): Boolean =
    // macOS leaves out invisible characters. Windows leaves out dots and spaces at the end, and
    // reads what follows a colon as a stream of the file
    val visible = name.filterNot(c =>
      c >= '\u200c' && c <= '\u200f' || c >= '\u202a' && c <= '\u202e' ||
        c >= '\u206a' && c <= '\u206f' || c == '\ufeff'
    )
    val base    = visible.takeWhile(_ != ':')
    val trimmed = base.substring(0, base.lastIndexWhere(c => c != '.' && c != ' ') + 1)
    MetaNames(CatalogSemantics.foldCase(trimmed))

  enum ChangeKind:
    case Added,
      Modified,
      Deleted

  /** A local change of one path against the base version */
  case class Change(path: String, kind: ChangeKind)

  enum ConflictReason:
    /** Both sides changed overlapping lines: the file holds conflict markers */
    case Text

    /** Both sides changed a file that doesn't merge as text */
    case Binary

    /** One side deleted a file the other changed */
    case Deleted

    /**
      * A file on one side is a folder, or an untracked file, on the other, or the folder has a name
      * that differs only in case and its file system takes the two as one
      */
    case Folder

    /**
      * A checkpoint found the path changed on the branch: the local version went to a conflict
      * branch, and the file stays as it is, out of checkpoints, until resolved
      */
    case Parked

  /** A path that a pull couldn't merge, or a checkpoint parked on conflict branch `branch` */
  case class Conflict(path: String, reason: ConflictReason, branch: Option[String] = None)

  /**
    * What a checkpoint did: the commit of the changes that didn't conflict, the paths it parked
    * (each with its conflict branch), and the paths a resolver settled
    */
  case class Checkpoint(commit: CommitResult, parked: Seq[Conflict], settled: Seq[String])

  /**
    * The branch and base of a working copy, its local changes, its conflicts, and the paths a lazy
    * clone left out that aren't fetched yet
    */
  case class Status(
      branch: String,
      base: Long,
      changes: Seq[Change],
      conflicts: Seq[Conflict],
      unfetched: Seq[String] = Nil
  )

  /**
    * What a pull or checkout did: the version the folder now follows, the paths it wrote or
    * deleted, the paths it merged by lines, and the conflicts left
    */
  case class UpdateResult(
      version: Long,
      updated: Seq[String],
      merged: Seq[String],
      conflicts: Seq[Conflict]
  )

  /**
    * What a commit did: its version (None: nothing to commit), the changes it committed, and the
    * paths other writers changed that it brought into the folder. Of these, a file that was edited
    * while the commit ran is merged, or a conflict
    */
  case class CommitResult(
      version: Option[Long],
      committed: Seq[Change],
      updated: Seq[String],
      merged: Seq[String] = Nil,
      conflicts: Seq[Conflict] = Nil
  )

  /**
    * Clones workspace `workspace` of the database at `database` into `dir`, which must be missing
    * or empty: the files of branch `branch` at version `at` (the latest without), and the metadata
    */
  def clone(
      database: String,
      workspace: String,
      dir: IOPath,
      branch: String = LogBranches.Main,
      at: Option[Long] = None,
      profile: Option[String] = None,
      options: Option[String] => DatabaseStoreOptions = _ => DatabaseStoreOptions.default,
      lazyFiles: Boolean = false,
      readOnly: Boolean = false,
      pinned: Boolean = false
  ): WorkingCopy =
    if FileSystem.exists(dir) && !(
        FileSystem.isDirectory(dir) &&
          FileSystem.list(dir, ListOptions(includeHidden = true)).isEmpty
      )
    then
      throw StatusCode.INVALID_ARGUMENT.newException(s"${dir} exists and is not an empty folder")
    val root = database.stripSuffix("/")
    val w    = new LogWarehouse(root, LogWarehouse.open(root, options(profile)))
    if branch != LogBranches.Main then
      w.useBranch(branch)
    val c   = w.catalog
    val seq = at.getOrElse(c.head)
    val id  = w
      .workspaceIdAt(workspace, seq)
      .getOrElse(
        throw StatusCode
          .TABLE_NOT_FOUND
          .newException(s"Workspace not found at version ${seq}: ${workspace}")
      )
    CatalogExpiry.checkRetained(c, Some(id), seq, workspace)
    val all     = SortedMap.from(c.at(seq).entries(id).filterNot((p, _) => isReserved(p)))
    val clashes = LocalNames.clashes(all.keys)
    if clashes.nonEmpty && LocalNames.ignoresCaseAt(dir) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Can't clone ${workspace} to ${dir}, whose file system ignores case. Rename one of each " +
            s"pair in the workspace first: ${clashes
                .take(10)
                .map((a, b) => s"${a} and ${b}")
                .mkString(", ")}${
                if clashes.size > 10 then
                  s", and ${clashes.size - 10} more"
                else
                  ""
              }"
        )
    FileSystem.createDirectoryIfNotExists(dir)
    // A lazy clone leaves out the files stored one per object, at least PackThreshold bytes
    val (later, files) = all.partition((_, e) => lazyFiles && isLarge(e))
    val written        = SortedMap.newBuilder[String, (WorkspaceEntry, LocalFile)]
    val folders        = collection.mutable.Set.empty[String]
    // One object at a time, so a clone holds one pack's files, not the workspace's
    files
      .toSeq
      .groupBy(_._2.objectPath)
      .foreach { (_, group) =>
        val bytes = w.readEntries(group.map(_._2))
        group
          .flatMap((p, _) => folderNames(p))
          .distinct
          .sorted
          .foreach { f =>
            if folders.add(f) then
              FileSystem.createDirectoryIfNotExists(dir / f)
          }
        val chunks = group.grouped(ScanChunk).toIndexedSeq
        LogCatalog
          .parallelCalls(chunks.size)(i =>
            chunks(i).map((p, e) =>
              p -> (e, writeLocal(dir, p, bytes(e), e.mode, readOnly || pinned, mkdirs = false))
            )
          )
          .foreach(written ++= _)
      }
    // As in git's index, a written file counts as hashed when the index is written, so a status
    // hashes again only the files written within RacyMillis of it
    val indexedAt = System.currentTimeMillis()
    val entries   =
      written
        .result()
        .map { case (p, (e, f)) =>
          p -> IndexEntry(e.sha256, e.mode, f.mtime.map(m => Stat(f.size, m, e.sha256, indexedAt)))
        } ++ later.map((p, e) => p -> IndexEntry(e.sha256, e.mode, None, lazyFile = true))
    val state = State(
      root,
      workspace,
      id,
      branch,
      c.branchId,
      seq,
      profile,
      readOnly || pinned,
      pinned,
      lazyFiles
    )
    writeState(dir, state)
    writeIndex(dir, state, Index(entries), Nil)
    new WorkingCopy(dir, state, options)

  end clone

  /**
    * The working copy that holds `dir`: the nearest folder at or above it with
    * `.wvlet/workspace.json`. `profile` replaces the AWS profile the clone recorded
    */
  def open(
      dir: IOPath,
      profile: Option[String] = None,
      options: Option[String] => DatabaseStoreOptions = _ => DatabaseStoreOptions.default
  ): WorkingCopy =
    def find(d: IOPath): Option[IOPath] =
      if FileSystem.isFile(d / MetaFolder / "workspace.json") then
        Some(d)
      else
        d.parent.flatMap(find)
    val start =
      if dir.isAbsolute then
        dir
      else
        FileSystem.currentDirectory.resolve(dir).normalize
    val root = find(start).getOrElse(
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${dir} is not in a workspace folder: clone one with wvlet workspace clone")
    )
    val state = readState(root)
    new WorkingCopy(root, profile.fold(state)(p => state.copy(profile = Some(p))), options)

  // Paths whose lock a working copy of this process holds: file locks don't exclude in-process
  private val held = mutable.Set.empty[String]

  /** How long a command waits for another process's lock on a folder */
  val LockWaitMillis = 120000L

  /**
    * Locks `file` for this process and others, waiting up to [[LockWaitMillis]]. Returns the
    * release. Where the platform has no file locks, only this process is excluded
    */
  private[lstore] def acquire(file: IOPath, waitMillis: Long = LockWaitMillis): () => Unit =
    val key      = file.path
    val deadline = System.currentTimeMillis() + waitMillis
    def busy()   = StatusCode
      .INVALID_ARGUMENT
      .newException(
        s"${file
            .parent
            .flatMap(_.parent)
            .getOrElse(file)} is busy: another command or mount holds it"
      )
    var lock = Option.empty[wvlet.uni.io.FileLock]
    var got  = false
    while !got do
      val mine = held.synchronized(
        if held.contains(key) then
          false
        else
          held += key;
          true
      )
      if mine then
        val l =
          try
            FileSystem.tryLock(file)
          catch
            case _: UnsupportedOperationException =>
              // No file locks here (Scala.js): exclude this process only
              Some(null)
            case e: Throwable =>
              held.synchronized(held -= key)
              throw e
        l match
          case Some(x) =>
            lock = Option(x)
            got = true
          case None =>
            held.synchronized(held -= key)
      if !got then
        if !WorkingCopyCompat.canWait || System.currentTimeMillis() > deadline then
          throw busy()
        WorkingCopyCompat.sleep(50)
    () =>
      try lock.foreach(_.close())
      finally held.synchronized(held -= key)

  end acquire

  // Whether a lazy clone leaves the entry's file out until it is read
  private def isLarge(e: WorkspaceEntry): Boolean =
    e.offset.isEmpty && e.bytes >= LogWorkspaces.PackThreshold

  /**
    * Whether `text` holds a line of git's conflict markers. The line between the sides doesn't
    * count: a text can have one of its own, such as the underline of a heading
    */
  def hasMarkers(text: String): Boolean = TextLines
    .split(text)
    .exists(l => Seq("<<<<<<< ", "||||||| ", ">>>>>>> ").exists(l.startsWith))

  // The folders of `path`, outermost first: `a` and `a/b` for `a/b/c`
  private def folderNames(path: String): Seq[String] =
    val segments = path.split('/')
    (1 until segments.length).map(n => segments.take(n).mkString("/"))

  // Writes `bytes` to `path` under `dir`, creating its folders, and returns its stat
  private def writeLocal(
      dir: IOPath,
      path: String,
      bytes: Array[Byte],
      mode: String,
      readOnly: Boolean = false,
      mkdirs: Boolean = true
  ): LocalFile =
    if mkdirs then
      folderNames(path).foreach(f => FileSystem.createDirectoryIfNotExists(dir / f))
    val f = dir / path
    // A read-only mount's file takes the branch's new version
    if FileSystem.isFile(f) then
      setWritable(f, true)
    FileSystem.writeBytes(f, bytes)
    val info = FileSystem.info(f)
    val exec = info.permissions.map(_.ownerExecute)
    val want = mode == WorkspaceEntry.ExecutableMode
    if exec.exists(_ != want) then
      try
        val p = info.permissions.get
        FileSystem.setPermissions(
          f,
          if want then
            p | PermSet(PermSet.OwnerExecute | PermSet.GroupExecute | PermSet.OtherExecute)
          else
            p.diff(PermSet(PermSet.AnyExecute))
        )
      catch
        case NonFatal(_) =>
        // A file system without modes keeps the file as it is
    if readOnly then
      setWritable(f, false)
    val after = FileSystem.info(f)
    LocalFile(
      after.size,
      after.lastModified.map(_.toEpochMilli),
      after.permissions.map(_.ownerExecute)
    )

  end writeLocal

  // Adds or removes write permission of `f`, where the file system has modes
  private def setWritable(f: IOPath, writable: Boolean): Unit =
    try
      FileSystem
        .info(f)
        .permissions
        .filter(_.ownerWrite != writable)
        .foreach { p =>
          val w = PermSet(PermSet.OwnerWrite | PermSet.GroupWrite | PermSet.OtherWrite)
          FileSystem.setPermissions(
            f,
            if writable then
              p | PermSet(PermSet.OwnerWrite)
            else
              p.diff(w)
          )
        }
    catch
      case NonFatal(_) =>
        ()

  // ---- Metadata files ----

  private def meta(dir: IOPath, name: String): IOPath = dir / MetaFolder / name

  // Replaces a metadata file at once, so a crash leaves the old or the new one
  private def writeMeta(dir: IOPath, name: String, json: JSONValue): Unit =
    FileSystem.createDirectoryIfNotExists(dir / MetaFolder)
    val tmp = meta(dir, s"${name}.tmp")
    FileSystem.writeString(tmp, json.toJSON)
    FileSystem.atomicReplace(tmp, meta(dir, name))

  private def readMeta(dir: IOPath, name: String): Option[Map[String, JSONValue]] =
    val f = meta(dir, name)
    if FileSystem.isFile(f) then
      JSON.parse(FileSystem.readString(f)) match
        case JSONObject(fields) =>
          Some(fields.toMap)
        case _ =>
          throw invalid(f)
    else
      None

  private def invalid(f: IOPath) = StatusCode
    .UNEXPECTED_STATE
    .newException(s"Invalid working copy metadata: ${f}; clone the workspace again")

  private def str(m: Map[String, JSONValue], k: String, f: IOPath): String =
    m.get(k) match
      case Some(JSONString(s)) =>
        s
      case _ =>
        throw invalid(f)

  private def long(m: Map[String, JSONValue], k: String, f: IOPath): Long =
    m.get(k) match
      case Some(JSONLong(n)) =>
        n
      case _ =>
        throw invalid(f)

  // workspace.json: what a clone fixes, the database and workspace
  private def writeState(dir: IOPath, s: State): Unit = writeMeta(
    dir,
    "workspace.json",
    JSONObject(
      Seq("database" -> JSONString(s.database), "workspace" -> JSONString(s.workspace)) ++
        s.profile.map(p => "profile" -> JSONString(p)).toSeq ++
        Option.when(s.readOnly)("read_only" -> JSONBoolean(true)).toSeq ++
        Option.when(s.pinned)("pinned" -> JSONBoolean(true)).toSeq ++
        Option.when(s.lazyFiles)("lazy" -> JSONBoolean(true)).toSeq
    )
  )

  // The state of the working copy at `dir`: workspace.json, then what index.json follows
  private def readState(dir: IOPath): State =
    val f  = meta(dir, "workspace.json")
    val m  = readMeta(dir, "workspace.json").getOrElse(throw invalid(f))
    val i  = meta(dir, "index.json")
    val x  = readMeta(dir, "index.json").getOrElse(throw invalid(i))
    val id =
      str(x, "workspace_id", i).split('.') match
        case Array(s, t, o) =>
          LogId(s.toLong, t.toInt, o.toInt)
        case _ =>
          throw invalid(i)
    State(
      str(m, "database", f),
      str(m, "workspace", f),
      id,
      str(x, "branch", i),
      str(x, "branch_id", i),
      long(x, "base", i),
      m.get("profile")
        .collect { case JSONString(p) =>
          p
        },
      m.get("read_only").contains(JSONBoolean(true)),
      m.get("pinned").contains(JSONBoolean(true)),
      m.get("lazy").contains(JSONBoolean(true))
    )

  // index.json: the branch and base version, their entries, and the conflicts, replaced at once
  private def writeIndex(dir: IOPath, s: State, index: Index, cs: Seq[Conflict]): Unit = writeMeta(
    dir,
    "index.json",
    JSONObject(
      Seq(
        "workspace_id" -> JSONString(s.workspaceId.toString),
        "branch"       -> JSONString(s.branch),
        "branch_id"    -> JSONString(s.branchId),
        "base"         -> JSONLong(s.base),
        "conflicts"    ->
          JSONArray(
            cs.map(c =>
                JSONObject(
                  Seq(
                    "path"   -> JSONString(c.path),
                    "reason" -> JSONString(c.reason.toString.toLowerCase)
                  ) ++ c.branch.map(b => "branch" -> JSONString(b)).toSeq
                )
              )
              .toIndexedSeq
          ),
        "entries" ->
          JSONArray(
            index
              .entries
              .map { (p, e) =>
                JSONObject(
                  Seq(
                    "path"   -> JSONString(p),
                    "sha256" -> JSONString(e.sha256),
                    "mode"   -> JSONString(e.mode)
                  ) ++
                    e.stat
                      .toSeq
                      .flatMap(s =>
                        Seq(
                          "size"         -> JSONLong(s.size),
                          "mtime"        -> JSONLong(s.mtime),
                          "local_sha256" -> JSONString(s.sha256),
                          "hashed_at"    -> JSONLong(s.hashedAt)
                        )
                      ) ++ Option.when(e.lazyFile)("lazy" -> JSONBoolean(true)).toSeq
                )
              }
              .toIndexedSeq
          )
      )
    )
  )

  // The entries and conflicts of index.json
  private def readIndex(dir: IOPath): (Index, Seq[Conflict]) =
    val f = meta(dir, "index.json")
    val m = readMeta(dir, "index.json").getOrElse(throw invalid(f))
    def objects(k: String): Seq[Map[String, JSONValue]] =
      m.get(k) match
        case Some(JSONArray(es)) =>
          es.toSeq
            .map {
              case JSONObject(fs) =>
                fs.toMap
              case _ =>
                throw invalid(f)
            }
        case _ =>
          throw invalid(f)
    val entries = objects("entries").map { e =>
      val stat = e
        .get("local_sha256")
        .map(_ =>
          Stat(
            long(e, "size", f),
            long(e, "mtime", f),
            str(e, "local_sha256", f),
            long(e, "hashed_at", f)
          )
        )
      str(e, "path", f) ->
        IndexEntry(
          str(e, "sha256", f),
          str(e, "mode", f),
          stat,
          e.get("lazy").contains(JSONBoolean(true))
        )
    }
    val conflicts = objects("conflicts").map { c =>
      Conflict(
        str(c, "path", f),
        ConflictReason
          .values
          .find(_.toString.equalsIgnoreCase(str(c, "reason", f)))
          .getOrElse(throw invalid(f)),
        c.get("branch")
          .collect { case JSONString(b) =>
            b
          }
      )
    }
    // A folder that an older version cloned may hold them
    (
      Index(SortedMap.from(entries).filterNot((p, _) => isReserved(p))),
      conflicts.filterNot(c => isReserved(c.path))
    )

  end readIndex

end WorkingCopy
