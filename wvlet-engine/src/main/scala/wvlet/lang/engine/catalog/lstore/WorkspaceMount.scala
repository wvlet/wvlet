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
import wvlet.lang.lstore.LogBranches
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.IOWatch
import wvlet.uni.io.IOWatcher
import wvlet.uni.io.ListOptions
import wvlet.uni.io.WatchOptions
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.util.ULID

import java.util.concurrent.atomic.AtomicLong
import scala.util.control.NonFatal

/**
  * A mount (an agent drive): a [[WorkingCopy]] whose edits a daemon commits as checkpoints. The
  * caller drives it with [[tick]] (the CLI from a loop, Treasure Work from its own timer); a
  * watcher of the folder only tells it when files changed, and each checkpoint scans the folder, so
  * a missed event delays a checkpoint and loses nothing. Other processes ask it to checkpoint or
  * stop through request files under `.wvlet/requests/` ([[WorkspaceMount.request]])
  */
class WorkspaceMount private (
    val copy: WorkingCopy,
    val options: WorkspaceMount.Options,
    release: () => Unit
):
  import WorkspaceMount.*

  private val dir        = copy.dir
  private val lastEvent  = AtomicLong(0L)
  private val dirtySince = AtomicLong(0L)
  private var lastTry    = System.currentTimeMillis()
  private var watcher    = Option.empty[IOWatcher]
  private var stopped    = false
  private var last       = Option.empty[(Long, Long)]
  @volatile
  private var stopAsked = false

  // Where to answer the unmount requests, at stop
  private var unmountAnswers = List.empty[IOPath]

  /** Whether a request or [[requestStop]] asked the mount to stop */
  def stopRequested: Boolean = stopAsked

  /** Asks the loop that drives [[tick]] to stop, as `wvlet workspace unmount` does */
  def requestStop(): Unit = stopAsked = true

  /** The mount's mode: read-write, read-only (following its branch), or pinned to a version */
  def mode: String =
    if copy.isPinned then
      "pinned"
    else if copy.isReadOnly then
      "read-only"
    else
      "read-write"

  /**
    * Starts watching the folder, and commits the edits a previous run left unchecked (a killed
    * sandbox's), so nothing waits for the next edit
    */
  def start(): Option[WorkingCopy.Checkpoint] =
    watcher =
      try
        Some(IOWatch.watch(dir, WatchOptions.default.withRecursive(true))(e => onEvent(e.path)))
      catch
        case NonFatal(_) =>
          // No watcher here: the rescan in tick() still finds every edit
          None
    val first =
      if writable then
        checkpointNow(None)
      else
        None
    writeStatus()
    first

  private def writable: Boolean = !copy.isReadOnly

  private def onEvent(p: IOPath): Unit =
    val rel = p.posixPath.stripPrefix(dir.posixPath).stripPrefix("/")
    if !WorkingCopy.isReserved(rel) then
      val now = System.currentTimeMillis()
      lastEvent.set(now)
      dirtySince.compareAndSet(0L, now)

  /**
    * Does what is due at `now`: answers requests, commits a checkpoint once the folder has been
    * quiet for the checkpoint interval (or edits went on for five intervals), rescans every four
    * intervals for edits a watcher missed, and pulls a read-only mount's branch every interval.
    * Returns the checkpoint it made, if any
    */
  def tick(now: Long = System.currentTimeMillis()): Option[WorkingCopy.Checkpoint] =
    if stopped then
      throw StatusCode.INVALID_ARGUMENT.newException(s"The mount of ${dir} has stopped")
    answerRequests()
    options.checkpointMillis match
      case Some(quiet) if writable =>
        val since = dirtySince.get()
        val due   =
          (since > 0 && (now - lastEvent.get() >= quiet || now - since >= quiet * 5)) ||
            now - lastTry >= quiet * 4
        if due then
          checkpointNow(None)
        else
          None
      case Some(quiet) if !copy.isPinned && now - lastTry >= quiet =>
        lastTry = now
        copy.pull()
        None
      case _ =>
        None

  /** Commits a checkpoint now ([[WorkingCopy.checkpoint]]), with `message` when given */
  def checkpointNow(message: Option[String]): Option[WorkingCopy.Checkpoint] =
    lastTry = System.currentTimeMillis()
    dirtySince.set(0L)
    val c = copy.checkpoint(message, options.resolver)
    c.commit.version.foreach(v => last = Some((v, System.currentTimeMillis())))
    writeStatus()
    Some(c)

  /**
    * Stops the mount: a last checkpoint (none for a read-only mount, whose files get their write
    * permission back), then the watcher and the lock go
    */
  def stop(): Option[WorkingCopy.Checkpoint] =
    if stopped then
      None
    else
      var answer: JSONObject = failure(StatusCode.UNEXPECTED_STATE, "The mount stopped")
      try
        val c =
          if writable then
            checkpointNow(None)
          else
            copy.makeWritable()
            None
        answer = ok(c)
        c
      catch
        case NonFatal(e) =>
          answer = failure(e)
          throw e
      finally
        stopped = true
        watcher.foreach(w => w.close())
        FileSystem.deleteIfExists(dir / WorkingCopy.MetaFolder / StatusFile)
        // An unmount request is answered with the last checkpoint, once it is made
        unmountAnswers.foreach(writeAtomic(_, answer.toJSON))
        unmountAnswers = Nil
        release()

  // Drops the mount without a last checkpoint, as a killed process would (for tests)
  private[lstore] def abandon(): Unit =
    stopped = true
    watcher.foreach(w => w.close())
    release()

  // Answers each request file once, oldest first
  private def answerRequests(): Unit =
    val folder = dir / WorkingCopy.MetaFolder / RequestFolder
    if FileSystem.isDirectory(folder) then
      FileSystem
        .list(folder, ListOptions(includeHidden = true))
        .map(_.fileName)
        .filter(_.endsWith(".json"))
        .sorted
        .foreach { name =>
          val f      = folder / name
          val id     = name.stripSuffix(".json")
          val done   = folder / s"${id}.done"
          val answer =
            try
              val m =
                JSON.parse(FileSystem.readString(f)) match
                  case JSONObject(fs) =>
                    fs.toMap
                  case _ =>
                    Map.empty[String, JSONValue]
              m.get("kind") match
                case Some(JSONString("checkpoint")) =>
                  val msg = m
                    .get("message")
                    .collect { case JSONString(s) =>
                      s
                    }
                  Some(ok(checkpointNow(msg)))
                case Some(JSONString("unmount")) =>
                  requestStop()
                  unmountAnswers ::= done
                  None
                case other =>
                  Some(
                    failure(
                      StatusCode.INVALID_ARGUMENT,
                      s"Unknown request: ${other.getOrElse("none")}"
                    )
                  )
            catch
              case NonFatal(e) =>
                Some(failure(e))
          FileSystem.deleteIfExists(f)
          answer.foreach(a => writeAtomic(done, a.toJSON))
        }
    end if

  end answerRequests

  private def ok(c: Option[WorkingCopy.Checkpoint]): JSONObject = JSONObject(
    Seq("ok" -> JSONBoolean(true)) ++
      c.toSeq
        .flatMap(c =>
          c.commit.version.map(v => "version" -> JSONLong(v)).toSeq ++
            Seq(
              "parked"   -> JSONArray(c.parked.map(p => JSONString(p.path)).toIndexedSeq),
              "branches" ->
                JSONArray(c.parked.flatMap(_.branch).distinct.map(JSONString(_)).toIndexedSeq)
            )
        )
  )

  private def failure(code: StatusCode, message: String): JSONObject = JSONObject(
    Seq("ok" -> JSONBoolean(false), "code" -> JSONString(code.name), "error" -> JSONString(message))
  )

  private def failure(e: Throwable): JSONObject =
    e match
      case w: WvletLangException =>
        failure(w.statusCode, w.getMessage)
      case other =>
        failure(StatusCode.UNEXPECTED_STATE, String.valueOf(other.getMessage))

  // .wvlet/mount.json: what `status` shows of a running mount
  private def writeStatus(): Unit = writeAtomic(
    dir / WorkingCopy.MetaFolder / StatusFile,
    JSONObject(
      Seq(
        "mode"              -> JSONString(mode),
        "checkpoint_millis" -> options.checkpointMillis.fold[JSONValue](JSONNull())(JSONLong(_))
      ) ++
        last
          .toSeq
          .flatMap((v, t) =>
            Seq("last_checkpoint" -> JSONLong(v), "last_checkpoint_millis" -> JSONLong(t))
          )
    ).toJSON
  )

end WorkspaceMount

object WorkspaceMount:
  /** The status file of a running mount, under `.wvlet/` */
  val StatusFile = "mount.json"

  /** The folder of request files, under `.wvlet/` */
  val RequestFolder = "requests"

  private val LockFile = "mount.lock"

  // A command that looks for a running mount holds the lock for an instant ([[ifNotMounted]])
  private val LockWaitMillis = 2000L

  /**
    * How a mount runs: the quiet time before a checkpoint (None: only on request and at stop), and
    * a resolver command for conflicting checkpoints
    */
  case class Options(
      checkpointMillis: Option[Long] = Some(30000L),
      resolver: Option[String] = None
  ):
    def withCheckpointMillis(ms: Long): Options = copy(checkpointMillis = Some(ms))
    def noCheckpointMillis(): Options           = copy(checkpointMillis = None)
    def withResolver(cmd: String): Options      = copy(resolver = Some(cmd))
    def noResolver(): Options                   = copy(resolver = None)

  /**
    * What to mount: workspace `workspace` of the database at `database` into `dir`, following
    * `branch` (main without), or a new branch `fork` forked from it, or read-only at version `at`
    * or snapshot `snapshot`, or read-only following the branch. `lazyFiles` leaves large files out
    * until read
    */
  case class Spec(
      database: String,
      workspace: String,
      dir: IOPath,
      branch: Option[String] = None,
      at: Option[Long] = None,
      snapshot: Option[String] = None,
      fork: Option[String] = None,
      readOnly: Boolean = false,
      lazyFiles: Boolean = false,
      profile: Option[String] = None
  )

  /**
    * Mounts `spec`: clones it into an empty or missing folder, or reopens the working copy the
    * folder already holds (a restart), and takes the folder's mount lock, so one daemon runs per
    * folder. Call [[WorkspaceMount.start]] next
    */
  def open(
      spec: Spec,
      options: Options = Options(),
      storeOptions: Option[String] => DatabaseStoreOptions = _ => DatabaseStoreOptions.default
  ): WorkspaceMount =
    val pinned = spec.at.isDefined || spec.snapshot.isDefined
    if Seq(spec.at.isDefined, spec.snapshot.isDefined, spec.fork.isDefined).count(identity) > 1 then
      throw StatusCode.INVALID_ARGUMENT.newException("Mount one of --at, --snapshot, or --fork")
    if spec.fork.isDefined && spec.readOnly then
      throw StatusCode.INVALID_ARGUMENT.newException("A forked mount is read-write")
    val meta = spec.dir / WorkingCopy.MetaFolder / "workspace.json"
    val copy =
      if FileSystem.isFile(meta) then
        val wc                     = WorkingCopy.open(spec.dir, spec.profile, storeOptions)
        val want                   = spec.fork.orElse(spec.branch).getOrElse(LogBranches.Main)
        def mismatch(what: String) = StatusCode
          .INVALID_ARGUMENT
          .newException(s"${spec.dir} holds ${what}: mount it as it was, or into a new folder")
        val root = spec.database.stripSuffix("/")
        // The warehouse at `root`, which may be the copy's under another path
        lazy val named = new LogWarehouse(root, LogWarehouse.open(root, storeOptions(spec.profile)))
        if wc.workspace != spec.workspace then
          throw mismatch(s"workspace ${wc.workspace}, not ${spec.workspace}")
        if wc.database != root && wc.databaseId != named.catalog.protocol.id then
          throw mismatch(s"workspace ${wc.workspace} of database ${wc.database}, not of ${root}")
        if wc.branch != want && (spec.fork.isDefined || spec.branch.isDefined || !pinned) then
          throw mismatch(s"branch ${wc.branch}, not ${want}")
        if wc.isPinned != pinned || wc.isReadOnly != (spec.readOnly || pinned) then
          throw mismatch(
            if wc.isPinned then
              s"a read-only mount of version ${wc.base}"
            else if wc.isReadOnly then
              "a read-only mount"
            else
              "a read-write working copy"
          )
        if pinned then
          if wc.branch != LogBranches.Main then
            named.useBranch(wc.branch)
          val at = versionOf(named, spec)
          if !at.contains(wc.base) then
            throw mismatch(s"version ${wc.base}, not ${at.getOrElse("?")}")
        wc
      else
        val root = spec.database.stripSuffix("/")
        val from = spec.branch.getOrElse(LogBranches.Main)
        val w    = new LogWarehouse(root, LogWarehouse.open(root, storeOptions(spec.profile)))
        if from != LogBranches.Main then
          w.useBranch(from)
        val at     = versionOf(w, spec)
        val branch =
          spec.fork match
            case Some(name) =>
              w.catalog.createBranch(name)
              name
            case None =>
              from
        WorkingCopy.clone(
          root,
          spec.workspace,
          spec.dir,
          branch,
          at,
          spec.profile,
          storeOptions,
          spec.lazyFiles,
          readOnly = spec.readOnly,
          pinned = pinned
        )
    val release = WorkingCopy.acquire(
      spec.dir / WorkingCopy.MetaFolder / LockFile,
      waitMillis = LockWaitMillis
    )
    new WorkspaceMount(copy, options, release)

  end open

  /**
    * Asks the daemon mounting `dir` to `kind` ("checkpoint" or "unmount"), and waits up to
    * `waitMillis` for its answer. None when no daemon mounts the folder; then the caller acts
    * itself
    */
  def request(
      dir: IOPath,
      kind: String,
      message: Option[String] = None,
      waitMillis: Long = 120000L
  ): Option[Map[String, JSONValue]] =
    if ifNotMounted(dir)(()) then
      None
    else
      if !WorkingCopyCompat.canWait then
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException("Asking a running mount needs the JVM or native CLI")
      val folder = dir / WorkingCopy.MetaFolder / RequestFolder
      FileSystem.createDirectoryIfNotExists(folder)
      val id = ULID.newULIDString
      writeAtomic(
        folder / s"${id}.json",
        JSONObject(
          Seq("kind" -> JSONString(kind)) ++ message.map(m => "message" -> JSONString(m)).toSeq
        ).toJSON
      )
      val done       = folder / s"${id}.done"
      val deadline   = System.currentTimeMillis() + waitMillis
      def withdraw() = FileSystem.deleteIfExists(folder / s"${id}.json")
      // The lock may have been another command's that looked for a mount, or the mount's may have
      // gone with its process
      var mounted = true
      while mounted && !FileSystem.isFile(done) && System.currentTimeMillis() < deadline do
        WorkingCopyCompat.sleep(100)
        mounted = !ifNotMounted(dir)(withdraw())
      // A mount answers before it releases its lock
      if FileSystem.isFile(done) then
        val answer =
          JSON.parse(FileSystem.readString(done)) match
            case JSONObject(fs) =>
              fs.toMap
            case _ =>
              Map.empty[String, JSONValue]
        FileSystem.deleteIfExists(done)
        Some(answer)
      else if !mounted then
        None
      else
        withdraw()
        throw StatusCode
          .OPERATION_TIMED_OUT
          .newException(s"The mount of ${dir} didn't answer within ${waitMillis / 1000} s")
    end if

  end request

  // Runs `body` unless something holds the mount lock of `dir`, with no mount starting meanwhile;
  // returns whether it ran
  private def ifNotMounted(dir: IOPath)(body: => Unit): Boolean =
    val release =
      try
        Some(WorkingCopy.acquire(dir / WorkingCopy.MetaFolder / LockFile, waitMillis = 0L))
      catch
        case e: WvletLangException if e.statusCode == StatusCode.INVALID_ARGUMENT =>
          None
    release.foreach { r =>
      try body
      finally r()
    }
    release.isDefined

  // The version a pinned mount shows: --at, or --snapshot's
  private def versionOf(w: LogWarehouse, spec: Spec): Option[Long] = spec
    .snapshot
    .map(s =>
      w.catalog
        .latest
        .snapshot(s)
        .map(_.seq)
        .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException(s"No snapshot ${s}"))
    )
    .orElse(spec.at)

  // Writes a file at once, so a reader sees the old or the new one
  private def writeAtomic(f: IOPath, text: String): Unit =
    val tmp = IOPath.parse(s"${f.path}.tmp")
    FileSystem.writeString(tmp, text)
    FileSystem.atomicReplace(tmp, f)

end WorkspaceMount
