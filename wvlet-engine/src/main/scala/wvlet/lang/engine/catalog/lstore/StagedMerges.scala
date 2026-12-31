package wvlet.lang.engine.catalog.lstore

import wvlet.lang.lstore.JsonRecord
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogStorage
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import java.nio.charset.StandardCharsets

/**
  * Merges with conflicts (`design/lstore-format.md`, Staged merges). A staged merge is a series of
  * records `merges/<target branch id>/<merge id>/<n>.json`, each put if absent at the next number:
  * the first holds the source version and the conflicts, later ones a resolution each, a run that
  * found other conflicts, or the end. The part that merged isn't stored: the commit merges again at
  * the target's head with the resolutions, as the transaction whose id is the merge's
  */
object StagedMerges extends LogSupport:
  import WorkspaceMerge.*

  val folder = "merges/"

  private val expiryMargin = 3600 * 1000L

  /** A record of a staged merge */
  enum Record:
    /**
      * The merge of version `seq` of branch `source` ran at version `targetSeq`. With `pick`, it is
      * a pick of the changeset at `seq` (with its transaction ordinal, if one), whose `base` is the
      * version before it
      */
    case Run(
        source: String,
        sourceId: String,
        seq: Long,
        base: Option[(String, Long)],
        targetSeq: Long,
        conflicts: Seq[Conflict],
        message: String,
        author: String,
        time: Long,
        pick: Option[(PickOp, Option[Int])] = None
    )

    /** Settles a conflict whose sides are `sides` */
    case Resolve(
        workspace: LogId,
        path: String,
        sides: String,
        resolution: Resolution,
        author: String,
        time: Long
    )

    /** The merge committed, or was aborted */
    case End(committed: Boolean, time: Long)

  end Record

  /** The state the records of a staged merge leave: `first` is the time of its first one */
  case class Staged(
      id: String,
      last: Long,
      first: Long,
      run: Record.Run,
      resolutions: Resolutions,
      ended: Option[Record.End]
  ):
    def open: Seq[Conflict] = run.conflicts.filter(resolutionOf(_).isEmpty)

    def resolutionOf(c: Conflict): Option[Resolution] = resolutions
      .get((c.workspace, c.path))
      .filter(_._1 == c.sides)
      .map(_._2)

    /**
      * When it can't commit anymore: a margin before a grace period has passed, so a commit that
      * started in time lands before garbage collection sweeps a file uploaded for a resolution
      */
    def expiresAt: Long = first + LogStorage.GraceMillis - expiryMargin

    def isLive(now: Long): Boolean = ended.isEmpty && now < expiresAt

    /** `merge`, or the pick's operation */
    def operation: String = run.pick.fold("merge")(_._1.label)

  private def folderOf(branchId: String): String = s"${folder}${branchId}/"

  private[lstore] def path(branchId: String, id: String, n: Long): String =
    f"${folderOf(branchId)}${id}/${n}%020d.json"

  private def numberOf(p: String): Option[(String, String, Long)] =
    p.stripPrefix(folder).split('/') match
      case Array(branch, id, file) =>
        file.stripSuffix(".json").toLongOption.map((branch, id, _))
      case _ =>
        None

  // The state of a merge from its records 1, 2, ... until one is missing
  private def read(storage: LogStorage, branchId: String, id: String): Option[Staged] =
    def record(n: Long): Option[Record] = storage.read(path(branchId, id, n)).map(decode)
    record(1).collect { case first: Record.Run =>
      var s    = Staged(id, 1, first.time, first, Map.empty, None)
      var next = record(2)
      while next.isDefined do
        s =
          next.get match
            case r: Record.Run =>
              s.copy(run = r)
            case r: Record.Resolve =>
              s.copy(resolutions =
                s.resolutions.updated((r.workspace, r.path), (r.sides, r.resolution))
              )
            case e: Record.End =>
              s.copy(ended = s.ended.orElse(Some(e)))
        s = s.copy(last = s.last + 1)
        next = record(s.last + 1)
      s
    }

  // `read`, without the merges whose records this build can't read: one must not stop others
  private def readable(storage: LogStorage, branchId: String, id: String): Option[Staged] =
    try
      read(storage, branchId, id)
    catch
      case e: WvletLangException if e.statusCode == StatusCode.UNSUPPORTED_LOG_FORMAT =>
        warn(s"Skipping staged merge ${id}: ${e.getMessage}")
        None

  // Puts the record `f` makes of the latest state, again when another writer took its number
  private def append(c: LogCatalog, id: String)(f: Staged => Record): Staged =
    var done: Option[Staged] = None
    while done.isEmpty do
      val s = live(c, id)
      if c.database.putOwnIfAbsent(path(c.branchId, id, s.last + 1), encode(f(s))) then
        done = read(c.database, c.branchId, id)
    done.get

  /** The merges staged into branch `c` that neither ended nor expired, oldest first */
  def of(c: LogCatalog, now: Long = System.currentTimeMillis()): Seq[Staged] =
    val commits = c.latest
    c.database
      .list(folderOf(c.branchId), limit = Int.MaxValue)
      .flatMap(numberOf)
      .map(_._2)
      .distinct
      .sorted
      .flatMap(readable(c.database, c.branchId, _))
      // A process may have stopped between the commit and its end record
      .filter(s => s.isLive(now) && commits.commit(s.id).isEmpty)

  private def live(c: LogCatalog, id: String): Staged =
    def gone(reason: String) = StatusCode.INVALID_ARGUMENT.newException(s"Merge ${id} ${reason}")
    read(c.database, c.branchId, id) match
      case None =>
        throw gone(s"isn't staged on branch ${c.branch}")
      case Some(s) if s.ended.exists(_.committed) || c.latest.commit(id).isDefined =>
        throw gone("is already committed")
      case Some(s) if s.ended.isDefined =>
        throw gone("was aborted")
      case Some(s) if !s.isLive(System.currentTimeMillis()) =>
        throw gone("has expired: merge the branch again")
      case Some(s) =>
        s

  // The one staged merge of `c` that `id` names, or the only one `matches` when it is empty
  private def find(c: LogCatalog, id: Option[String], what: String)(
      matches: Staged => Boolean
  ): Staged =
    id match
      case Some(i) =>
        live(c, i)
      case None =>
        of(c).filter(matches) match
          case Seq(s) =>
            s
          case Nil =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"No staged merge into branch ${c.branch} has ${what}")
          case many =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Several merges into branch ${c.branch} have ${what}: name one of ${many
                    .map(s => s"${s.id} (from ${s.run.source})")
                    .mkString(", ")}"
              )

  /** What a merge, or a resolution, led to */
  enum Outcome:
    case UpToDate
    case Merged(version: Long, paths: Int)

    /**
      * The conflicts left of the staged merge `id`. `changed` when some of them weren't open
      * before: a first merge, or a branch that moved since
      */
    case Conflicts(id: String, conflicts: Seq[Conflict], changed: Boolean)

  /**
    * Merges the head of branch `source`, or its version `at`, into branch `c`: one commit, or with
    * conflicts, a staged merge. A merge of the same branch that is staged already runs again from
    * that version, keeping the resolutions whose sides didn't change
    */
  def merge(
      c: LogCatalog,
      source: String,
      message: Option[String] = None,
      author: String = "wvlet",
      at: Option[Long] = None
  ): Outcome =
    if source == c.branch then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Can't merge branch ${source} into itself")
    val from   = c.onBranch(source)
    val side   = Side(from, at.getOrElse(from.head))
    val staged = of(c).filter(s => s.run.pick.isEmpty && s.run.sourceId == from.branchId).lastOption
    staged match
      case Some(s) =>
        finish(c, s, message.getOrElse(s.run.message), author, Some(side))
      case None =>
        val id   = ULID.newULIDString
        val text = message.getOrElse(defaultMessage(source, c.branch))
        run(side, c, id, text, author) match
          case Result.UpToDate =>
            Outcome.UpToDate
          case Result.Merged(seq, n) =>
            Outcome.Merged(seq, n)
          case Result.Conflicts(p) =>
            c.database.put(path(c.branchId, id, 1), encode(runOf(p, text, author)))
            Outcome.Conflicts(id, p.conflicts, changed = true)

  end merge

  /**
    * Pick `p` on branch `c`: one commit, or with conflicts, a staged pick, which `resolve` and
    * `abort` settle as a merge. The same pick staged already runs again. `id` is its transaction
    * id, a new one by default. When a pick of that id ended before, its resolutions still count if
    * they leave nothing to commit; otherwise its conflicts are staged anew
    */
  def pick(
      c: LogCatalog,
      p: Pick,
      message: Option[String],
      author: String = "wvlet",
      id: Option[String] = None
  ): Outcome =
    val key    = (p.op, p.ordinal)
    val staged =
      of(c)
        .filter(s =>
          s.run.pick.contains(key) && s.run.sourceId == p.source.branchId && s.run.seq == p.seq
        )
        .lastOption
    staged match
      case Some(s) =>
        finish(c, s, message.getOrElse(s.run.message), author)
      case None =>
        val txId = id.getOrElse(ULID.newULIDString)
        val text = message.getOrElse(s"${p.op.label.capitalize} ${p.label}")
        runPick(p, c, txId, text, author) match
          case Result.UpToDate =>
            Outcome.UpToDate
          case Result.Merged(seq, n) =>
            Outcome.Merged(seq, n)
          case Result.Conflicts(plan) =>
            id.flatMap(readable(c.database, c.branchId, _)) match
              case Some(s) if s.isLive(System.currentTimeMillis()) =>
                // Another writer staged it meanwhile
                finish(c, s, text, author)
              case Some(s) if s.ended.isDefined && !changes(p, plan.target, s.resolutions) =>
                Outcome.UpToDate
              case _ =>
                // Record 1 first, as a merge without it doesn't exist
                if id.isDefined then
                  recordsOf(c, txId).foreach(c.database.delete(_))
                c.database.put(path(c.branchId, txId, 1), encode(pickRunOf(p, plan, text, author)))
                Outcome.Conflicts(txId, plan.conflicts, changed = true)
    end match

  end pick

  // The records of merge `id`, whether this build can read them or not, in order
  private def recordsOf(c: LogCatalog, id: String): Seq[String] =
    c.database.list(s"${folderOf(c.branchId)}${id}/", limit = Int.MaxValue).sorted

  /**
    * Whether a merge whose id starts with `prefix` was staged into branch `c`, also one that ended
    */
  def wasStaged(c: LogCatalog, prefix: String): Boolean =
    c.database.list(s"${folderOf(c.branchId)}${prefix}", limit = 1).nonEmpty

  private def pickRunOf(p: Pick, plan: Plan, message: String, author: String): Record.Run = Record
    .Run(
      p.source.branch,
      p.source.branchId,
      p.seq,
      Some(p.source.branchId -> (p.seq - 1)),
      plan.target.seq,
      plan.conflicts,
      message,
      author,
      System.currentTimeMillis(),
      Some((p.op, p.ordinal))
    )

  /** The error that reports a merge's conflicts, with the `next` steps to settle them */
  def conflictError(o: Outcome.Conflicts, next: String): WvletLangException =
    val shown = o.conflicts.take(10).map(c => s"${c.name}/'${c.path}' (${nameOf(c.reason)})")
    val more  = o.conflicts.size - shown.size
    StatusCode
      .MERGE_CONFLICT
      .newException(
        s"${o.conflicts.size} conflicts, staged as merge ${o.id}: ${shown.mkString(", ")}" + (
          if more > 0 then
            s", and ${more} more"
          else
            ""
        ) + s". ${next}"
      )

  private def runOf(p: Plan, message: String, author: String): Record.Run = Record.Run(
    p.source.catalog.branch,
    p.source.catalog.branchId,
    p.source.seq,
    p.mergeFrom.flatMap(_.base),
    p.target.seq,
    p.conflicts,
    message,
    author,
    System.currentTimeMillis()
  )

  // Merges again with the staged resolutions, and commits or records the conflicts left
  private def finish(
      c: LogCatalog,
      s: Staged,
      message: String,
      author: String,
      head: Option[Side] = None
  ): Outcome =
    committedAs(c, s.id) match
      case Some(Result.Merged(seq, n)) =>
        // Another session that settled the other conflicts committed this one's resolution too
        Outcome.Merged(seq, n)
      case _ =>
        // Not a merge another session aborted meanwhile
        live(c, s.id)
        // A merge run again takes the source's new head; a pick keeps its changeset
        val source = head.getOrElse(sourceOf(c, s))
        val result =
          s.run.pick match
            case Some((op, ordinal)) =>
              runPick(
                Pick(op, source.catalog, s.run.seq, ordinal),
                c,
                s.id,
                message,
                author,
                s.resolutions
              )
            case None =>
              run(source, c, s.id, message, author, s.resolutions)
        result match
          case Result.Conflicts(p) =>
            append(c, s.id)(_ =>
              s.run.pick match
                case Some((op, ordinal)) =>
                  pickRunOf(Pick(op, source.catalog, s.run.seq, ordinal), p, message, author)
                case None =>
                  runOf(p, message, author)
            )
            val known = s.open.map(x => (x.workspace, x.path)).toSet
            Outcome.Conflicts(
              s.id,
              p.conflicts,
              changed = p.conflicts.exists(x => !known((x.workspace, x.path)))
            )
          case Result.Merged(seq, n) =>
            end(c, s, committed = true)
            Outcome.Merged(seq, n)
          case Result.UpToDate =>
            end(c, s, committed = false)
            Outcome.UpToDate

  end finish

  // A committed merge is known from the log: the record only saves later readers the lookup
  private def end(c: LogCatalog, s: Staged, committed: Boolean): Unit =
    val latest = read(c.database, c.branchId, s.id).getOrElse(s)
    c.database
      .putIfAbsent(
        path(c.branchId, s.id, latest.last + 1),
        encode(Record.End(committed, System.currentTimeMillis()))
      )

  /**
    * Settles the conflict at `path` of workspace `workspace` (an id of branch `c`) and commits the
    * merge when no conflict is left. `how` gives the resolution from the merge's id and the
    * conflict
    */
  def resolve(
      c: LogCatalog,
      workspace: LogId,
      path: String,
      mergeId: Option[String] = None,
      author: String = "wvlet"
  )(how: (String, Conflict) => Resolution): Outcome =
    def at(s: Staged): Option[Conflict] = s
      .run
      .conflicts
      .find(x => x.workspace == workspace && x.path == path)
    val what     = s"a conflict at '${path}'"
    val s        = find(c, mergeId, what)(at(_).isDefined)
    val conflict = at(s).getOrElse(
      throw StatusCode.INVALID_ARGUMENT.newException(s"Merge ${s.id} doesn't have ${what}")
    )
    val resolution = how(s.id, conflict)
    if conflict.reason == ConflictReason.Folder && resolution != Resolution.Ours then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"'${path}' is a file on one branch and in the way of a folder on the other: keep ours, " +
            s"or commit a change to ${c.branch} that moves one of them, then merge again"
        )
    if conflict.reason == ConflictReason.NoBase && resolution == Resolution.Base then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"The merge base of '${path}' can't be read: use ours, theirs, or a file")
    val next =
      append(c, s.id)(_ =>
        Record.Resolve(
          workspace,
          path,
          conflict.sides,
          resolution,
          author,
          System.currentTimeMillis()
        )
      )
    // Settling a path may free the one in its way, which only another run tells
    if next.open.forall(_.reason == ConflictReason.Folder) then
      finish(c, next, next.run.message, next.run.author)
    else
      Outcome.Conflicts(next.id, next.open, changed = false)

  end resolve

  /**
    * Staged merge `id` of branch `c`, or its only one with open conflicts, with the input lines of
    * a [[MergeResolver]] for those conflicts
    */
  def resolverInput(c: LogCatalog, id: Option[String]): (String, Seq[(Conflict, String)]) =
    val s    = find(c, id, "open conflicts")(_.open.nonEmpty)
    val read = reader(c)
    (s.id, s.open.map(x => x -> MergeResolver.inputLine(s.id, x, read)))

  /** The open conflicts of staged merge `id` of branch `c` */
  def openOf(c: LogCatalog, id: String): Outcome = Outcome.Conflicts(id, live(c, id).open, false)

  private def sourceOf(c: LogCatalog, s: Staged): Side =
    def gone = StatusCode
      .INVALID_ARGUMENT
      .newException(
        s"Merge ${s.id} can't finish: branch ${s.run.source} was dropped. Abort the merge"
      )
    if s.run.source != LogBranches.Main && !c.branches.exists(_.name == s.run.source) then
      throw gone
    val from = c.onBranch(s.run.source)
    if from.branchId != s.run.sourceId then
      throw gone
    Side(from, s.run.seq)

  /**
    * Drops the staged merge `id` of branch `c`, or its only one. A merge another process is
    * committing at the same moment may still land; `revert` undoes it
    */
  def abort(c: LogCatalog, id: Option[String] = None): String =
    val s = find(c, id, "conflicts")(_ => true)
    append(c, s.id)(_ => Record.End(committed = false, System.currentTimeMillis()))
    s.id

  /** The columns of `system.merge_conflicts` */
  val conflictSchema: Schema = Schema(
    IndexedSeq(
      Field("merge_id", PType.Str),
      Field("operation", PType.Str),
      Field("source", PType.Str),
      Field("source_version", PType.Int64),
      Field("workspace", PType.Str),
      Field("path", PType.Str),
      Field("reason", PType.Str),
      Field("resolution", PType.Str),
      Field("base_object_path", PType.Str),
      Field("our_object_path", PType.Str),
      Field("their_object_path", PType.Str),
      Field("text", PType.Str),
      Field("expires_at", PType.TimestampTz)
    )
  )

  /**
    * `system.merge_conflicts`: the conflicts of the merges staged into branch `c`. `resolution` is
    * null while one is open, and `text` the line merge of an open one with git's markers, when both
    * sides are text
    */
  def conflictTable(c: LogCatalog, as: String): MemTable =
    val read  = reader(c)
    val found = of(c).flatMap(s => s.run.conflicts.map(s -> _)).toIndexedSeq
    val rows  =
      LogCatalog.parallelCalls(found.size) { i =>
        val (s, x)   = found(i)
        val resolved = s.resolutionOf(x).map(nameOf)
        val text     =
          if resolved.isDefined then
            None
          else
            try
              markedText(x, read)
            catch
              // An object a racing expiry deleted: the conflict still shows, and merging again helps
              case e: WvletLangException if e.statusCode == StatusCode.FILE_NOT_FOUND =>
                None
        Seq(
          s.id,
          s.operation,
          s.run.source,
          s.run.seq,
          x.name,
          x.path,
          nameOf(x.reason),
          resolved.orNull,
          x.base.map(_.objectPath).orNull,
          x.ours.map(_.objectPath).orNull,
          x.theirs.map(_.objectPath).orNull,
          text.orNull,
          s.expiresAt * 1000L
        )
      }
    MemTable(as, conflictSchema, Seq(LogSystemTables.batchOf(conflictSchema, rows)), Nil)

  end conflictTable

  // ---- Retention and garbage collection ----

  // The latest state of every staged merge of the database, of every target branch
  private def all(storage: LogStorage): Seq[Staged] = storage
    .list(folder, limit = Int.MaxValue)
    .flatMap(numberOf)
    .map((branch, id, _) => (branch, id))
    .distinct
    .flatMap((branch, id) => readable(storage, branch, id))

  /**
    * The versions open staged merges read, which an expiry pass over `branches` keeps until the
    * merges expire: the source's, and the merge base
    */
  private[lstore] def pins(
      storage: LogStorage,
      branches: Seq[(LogCatalog, Long)],
      now: Long
  ): Map[String, Seq[SubscriptionRecord]] =
    val byId = branches.map((b, _) => b.branchId -> b).toMap
    all(storage)
      .filter(_.isLive(now))
      .flatMap(s => ((s.run.sourceId, s.run.seq) +: s.run.base.toSeq).map(v => (s.run.time, v)))
      .flatMap { case (time, (id, seq)) =>
        byId
          .get(id)
          .flatMap { b =>
            val ids =
              b.relations
                .workspaces
                .entries
                .collect {
                  case (w, vs) if vs.exists(_.visibleAt(seq)) =>
                    w
                }
                .toSeq
                .sorted
            Option.when(ids.nonEmpty)(
              id -> SubscriptionRecord("staged_merge", b.branch, ids, seq, Long.MaxValue, time)
            )
          }
      }
      .groupMap(_._1)(_._2)

  end pins

  /**
    * Deletes the records of merges that ended, expired, or whose target was dropped, once all of
    * them are older than `cutoff`. Returns the deleted paths with their sizes. The first record
    * goes last, so an interrupted pass leaves a merge that reads as expired
    */
  def collect(storage: LogStorage, cutoff: Long): Seq[(String, Long)] =
    def old(i: Option[LogFileInfo]) = i.exists(_.modifiedMillis < cutoff)
    val gone                        = storage
      .listInfo(folder)
      .toSeq
      .flatMap((p, i) => numberOf(p).map((branch, id, n) => (branch, id) -> (n, p, i)))
      .groupMap(_._1)(_._2)
      .toSeq
      .sortBy(_._1)
      // A merge whose first record is past the grace period has ended or expired
      .filter((_, records) => records.forall(r => old(r._3)))
      .flatMap((_, records) => records.sortBy(-_._1))
    gone.foreach((_, p, _) => storage.deleteAll(Seq(p)))
    gone.map((_, p, i) => p -> i.fold(0L)(_.size))

  // ---- Codec ----

  private def str(s: String): JSONValue = JSONString(s)

  private def entryJSON(e: Option[WorkspaceEntry]): JSONValue =
    e.fold(JSONNull()) { e =>
      JSONObject(
        Seq(
          "object"   -> str(e.objectPath),
          "bytes"    -> JSONLong(e.bytes),
          "crc32"    -> JSONLong(e.crc32),
          "sha256"   -> str(e.sha256),
          "mode"     -> str(e.mode),
          "metadata" -> JSONObject(e.metadata.map((k, v) => k -> str(v)))
        ) ++ e.contentType.map(t => "content_type" -> str(t)) ++
          e.offset.map(o => "offset" -> JSONLong(o))
      )
    }

  private def conflictJSON(c: Conflict): JSONValue = JSONObject(
    Seq(
      "workspace" -> str(c.workspace.toString),
      "name"      -> str(c.name),
      "path"      -> str(c.path),
      "reason"    -> str(nameOf(c.reason)),
      "base"      -> entryJSON(c.base),
      "ours"      -> entryJSON(c.ours),
      "theirs"    -> entryJSON(c.theirs)
    )
  )

  /** The name of a reason in records and `system.merge_conflicts` */
  def nameOf(r: ConflictReason): String =
    r match
      case ConflictReason.NoBase =>
        "no_base"
      case other =>
        other.toString.toLowerCase

  /** The name of a resolution, as `resolve ... using` spells it */
  def nameOf(r: Resolution): String =
    r match
      case Resolution.Ours =>
        "ours"
      case Resolution.Theirs =>
        "theirs"
      case Resolution.Base =>
        "base"
      case Resolution.File(_) =>
        "file"

  private[lstore] def encode(r: Record): Array[Byte] =
    val fields =
      r match
        case r: Record.Run =>
          val (kind, extra) =
            r.pick match
              case Some((op, ordinal)) =>
                (
                  "pick",
                  Seq(
                    "operation" -> str(op.label),
                    "ordinal"   -> ordinal.fold(JSONNull(): JSONValue)(o => JSONLong(o.toLong))
                  )
                )
              case None =>
                (
                  "run",
                  Seq(
                    "base" ->
                      r.base
                        .fold(JSONNull(): JSONValue)((b, s) =>
                          JSONArray(IndexedSeq(str(b), JSONLong(s)))
                        )
                  )
                )
          Seq(
            "kind"      -> str(kind),
            "source"    -> str(r.source),
            "source_id" -> str(r.sourceId),
            "version"   -> JSONLong(r.seq)
          ) ++ extra ++
            Seq(
              "target_version" -> JSONLong(r.targetSeq),
              "conflicts"      -> JSONArray(r.conflicts.map(conflictJSON).toIndexedSeq),
              "message"        -> str(r.message),
              "author"         -> str(r.author),
              "time_millis"    -> JSONLong(r.time)
            )
        case r: Record.Resolve =>
          Seq(
            "kind"        -> str("resolve"),
            "workspace"   -> str(r.workspace.toString),
            "path"        -> str(r.path),
            "sides"       -> str(r.sides),
            "using"       -> str(nameOf(r.resolution)),
            "author"      -> str(r.author),
            "time_millis" -> JSONLong(r.time)
          ) ++ (
            r.resolution match
              case Resolution.File(e) =>
                Seq("file" -> entryJSON(Some(e)))
              case _ =>
                Nil
          )
        case r: Record.End =>
          Seq(
            "kind"  -> str("end"),
            "state" ->
              str(
                if r.committed then
                  "committed"
                else
                  "aborted"
              ),
            "time_millis" -> JSONLong(r.time)
          )
    JSONObject(fields).toJSON.getBytes(StandardCharsets.UTF_8)

  end encode

  private[lstore] def decode(bytes: Array[Byte]): Record =
    val text                        = String(bytes, StandardCharsets.UTF_8)
    def invalid: WvletLangException = StatusCode
      .UNSUPPORTED_LOG_FORMAT
      .newException(s"Invalid staged merge record: ${text}")
    class Fields(v: JSONValue):
      private val m =
        v match
          case JSONObject(e) =>
            e.toMap
          case _ =>
            throw invalid
      def get(k: String): Option[JSONValue] = m
        .get(k)
        .filter {
          case _: JSONNull =>
            false
          case _ =>
            true
        }
      def str(k: String): String =
        get(k) match
          case Some(JSONString(s)) =>
            s
          case _ =>
            throw invalid
      def long(k: String): Long = get(k).map(longOf).getOrElse(throw invalid)
      def id(k: String): LogId  = LogId.parse(str(k)).getOrElse(throw invalid)
    def longOf(v: JSONValue): Long =
      v match
        case JSONLong(x) =>
          x
        case JSONDouble(x) =>
          x.toLong
        case _ =>
          throw invalid
    def entry(v: JSONValue): WorkspaceEntry =
      val f = Fields(v)
      WorkspaceEntry(
        f.str("object"),
        f.long("bytes"),
        f.long("crc32"),
        f.str("sha256"),
        f.get("content_type").map(_ => f.str("content_type")),
        f.str("mode"),
        f.get("metadata") match
          case Some(JSONObject(kvs)) =>
            kvs.map {
              case (k, JSONString(s)) =>
                k -> s
              case _ =>
                throw invalid
            }
          case _ =>
            throw invalid
        ,
        f.get("offset").map(longOf)
      )
    def conflict(v: JSONValue): Conflict =
      val f = Fields(v)
      Conflict(
        f.id("workspace"),
        f.str("name"),
        f.str("path"),
        ConflictReason.values.find(r => nameOf(r) == f.str("reason")).getOrElse(throw invalid),
        f.get("base").map(entry),
        f.get("ours").map(entry),
        f.get("theirs").map(entry)
      )
    val f = Fields(JsonRecord.parse("staged merge record", text))
    f.str("kind") match
      case "run" | "pick" =>
        val pick =
          Option.when(f.str("kind") == "pick")(
            (
              PickOp.values.find(_.label == f.str("operation")).getOrElse(throw invalid),
              f.get("ordinal").map(longOf(_).toInt)
            )
          )
        Record.Run(
          f.str("source"),
          f.str("source_id"),
          f.long("version"),
          if pick.isDefined then
            Some(f.str("source_id") -> (f.long("version") - 1))
          else
            f.get("base")
              .map {
                case JSONArray(IndexedSeq(JSONString(b), s)) =>
                  b -> longOf(s)
                case _ =>
                  throw invalid
              }
          ,
          f.long("target_version"),
          f.get("conflicts") match
            case Some(JSONArray(cs)) =>
              cs.map(conflict)
            case _ =>
              throw invalid
          ,
          f.str("message"),
          f.str("author"),
          f.long("time_millis"),
          pick
        )
      case "resolve" =>
        Record.Resolve(
          f.id("workspace"),
          f.str("path"),
          f.str("sides"),
          f.str("using") match
            case "ours" =>
              Resolution.Ours
            case "theirs" =>
              Resolution.Theirs
            case "base" =>
              Resolution.Base
            case "file" =>
              Resolution.File(entry(f.get("file").getOrElse(throw invalid)))
            case _ =>
              throw invalid
          ,
          f.str("author"),
          f.long("time_millis")
        )
      case "end" =>
        Record.End(f.str("state") == "committed", f.long("time_millis"))
      case _ =>
        throw invalid
    end match

  end decode

end StagedMerges
