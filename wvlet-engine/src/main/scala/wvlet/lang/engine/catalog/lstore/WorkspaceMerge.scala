package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.expr.Encoding
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.text.Diff3
import wvlet.lang.lstore.text.TextLines
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.util.ULID

import java.nio.charset.StandardCharsets
import scala.collection.mutable

/**
  * The three-way merge of the workspaces of one branch into another
  * (`WvletFormal/LogCatalog/Merge.lean`). Only paths the source changed since the merge base
  * matter: each keeps the target's entry, takes the source's by reference, is written as a line
  * merge, or conflicts. A merge whose branches changed a table fails
  */
object WorkspaceMerge:
  import CatalogCondition.*
  import CatalogOp.*

  enum ConflictReason:
    /** Both sides changed overlapping lines */
    case Text

    /** Both sides changed a file that doesn't merge as text */
    case Binary

    /** Both sides changed the mode or the same metadata key */
    case Attributes

    /** One side deleted a file the other changed */
    case Deleted

    /** A file on one side is a folder on the other */
    case Folder

    /** The sides differ, and no merge base tells which of them changed the path */
    case NoBase

  /** A path the merge can't decide: its entries at the base, in the target, and in the source */
  case class Conflict(
      workspace: LogId,
      name: String,
      path: String,
      reason: ConflictReason,
      base: Option[WorkspaceEntry],
      ours: Option[WorkspaceEntry],
      theirs: Option[WorkspaceEntry]
  ):
    /** What a resolution was made for: it holds while the three sides stay the same */
    def sides: String =
      val json = JSONArray(
        Seq(base, ours, theirs)
          .map {
            case None =>
              JSONNull()
            case Some(e) =>
              JSONArray(
                (Seq(e.sha256, e.mode) ++ e.metadata.flatMap((k, v) => Seq(k, v)))
                  .map(JSONString(_))
                  .toIndexedSeq
              )
          }
          .toIndexedSeq
      )
      Encoding.sha256(json.toJSON.getBytes(StandardCharsets.UTF_8))

  /** How a conflict is settled: an entry of one side, or a file uploaded for it */
  enum Resolution:
    case Ours
    case Theirs
    case Base
    case File(entry: WorkspaceEntry)

  /** Resolutions by workspace id in the target and path, each with the sides it was made for */
  type Resolutions = Map[(LogId, String), (String, Resolution)]

  enum Outcome:
    case Keep

    /** The entry (None: no file) that one of the versions names, or with attributes of both */
    case Take(entry: Option[WorkspaceEntry])

    /** A new file, with the attributes of `entry` */
    case Write(bytes: Array[Byte], entry: WorkspaceEntry)
    case Conflict(reason: ConflictReason)

  private def keyOf(e: Option[WorkspaceEntry]) = e.map(LogWorkspaces.keyOf)

  /** The merge of one path, by its entries at the base, in the target, and in the source */
  def merge3(
      path: String,
      base: Option[WorkspaceEntry],
      ours: Option[WorkspaceEntry],
      theirs: Option[WorkspaceEntry],
      read: WorkspaceEntry => Array[Byte]
  ): Outcome =
    if keyOf(theirs) == keyOf(base) || keyOf(ours) == keyOf(theirs) then
      Outcome.Keep
    else if keyOf(ours) == keyOf(base) then
      Outcome.Take(theirs)
    else
      (ours, theirs) match
        case (Some(o), Some(t)) =>
          val attributes =
            for
              mode     <- three(base.map(_.mode), Some(o.mode), Some(t.mode))
              metadata <- metadataOf(base, o, t)
            yield (mode.get, metadata)
          attributes match
            case None =>
              Outcome.Conflict(ConflictReason.Attributes)
            case Some((mode, metadata)) =>
              def of(e: WorkspaceEntry) = e.copy(mode = mode, metadata = metadata)
              three(base.map(_.sha256), Some(o.sha256), Some(t.sha256)) match
                case Some(sha) =>
                  Outcome.Take(
                    Some(
                      of(
                        if sha.contains(o.sha256) then
                          o
                        else
                          t
                      )
                    )
                  )
                case None =>
                  mergeText(path, base, o, t, read).fold(
                    Outcome.Conflict(_),
                    Outcome.Write(_, of(o))
                  )
        case _ =>
          Outcome.Conflict(ConflictReason.Deleted)

  /**
    * The mode and metadata a conflict merges to, as an entry for the file that settles it: ours
    * where both sides changed them differently
    */
  def attributesOf(c: Conflict): WorkspaceEntry =
    (c.ours, c.theirs) match
      case (Some(o), Some(t)) =>
        val mode     = three(c.base.map(_.mode), Some(o.mode), Some(t.mode)).flatten
        val metadata = metadataOf(c.base, o, t)
        o.copy(mode = mode.getOrElse(o.mode), metadata = metadata.getOrElse(o.metadata))
      case _ =>
        c.ours
          .orElse(c.theirs)
          .orElse(c.base)
          .getOrElse(WorkspaceEntry("", 0, 0, "", LogWorkspaces.contentTypeOf(c.path)))

  // The value three sides agree on: None when both changed it to different ones
  private def three[A](base: Option[A], ours: Option[A], theirs: Option[A]): Option[Option[A]] =
    if ours == theirs || theirs == base then
      Some(ours)
    else if ours == base then
      Some(theirs)
    else
      None

  // Metadata merges per key
  private def metadataOf(
      base: Option[WorkspaceEntry],
      ours: WorkspaceEntry,
      theirs: WorkspaceEntry
  ): Option[Seq[(String, String)]] =
    val b      = base.map(_.metadata.toMap).getOrElse(Map.empty)
    val o      = ours.metadata.toMap
    val t      = theirs.metadata.toMap
    val merged = (o.keySet ++ t.keySet)
      .toSeq
      .sorted
      .map(k => k -> three(b.get(k), o.get(k), t.get(k)))
    Option.when(merged.forall(_._2.isDefined))(merged.flatMap((k, v) => v.flatten.map(k -> _)))

  private def contentTypeOf(path: String, sides: Option[WorkspaceEntry]*): Option[String] = sides
    .flatten
    .flatMap(_.contentType)
    .headOption
    .orElse(LogWorkspaces.contentTypeOf(path))

  // The text of each side, None when one of them doesn't merge as text
  private def textsOf(
      path: String,
      sides: Seq[Option[WorkspaceEntry]],
      read: WorkspaceEntry => Array[Byte]
  ): Option[Seq[String]] =
    val contentType = contentTypeOf(path, sides*)
    if !TextLines.textType(contentType) || sides.flatten.exists(_.bytes > TextLines.MaxTextBytes)
    then
      None
    else
      val bytes = sides.map(_.map(read).getOrElse(Array.emptyByteArray))
      Option.when(bytes.forall(TextLines.isText(contentType, _)))(
        bytes.map(String(_, StandardCharsets.UTF_8))
      )

  private def mergeText(
      path: String,
      base: Option[WorkspaceEntry],
      ours: WorkspaceEntry,
      theirs: WorkspaceEntry,
      read: WorkspaceEntry => Array[Byte]
  ): Either[ConflictReason, Array[Byte]] =
    textsOf(path, Seq(base, Some(ours), Some(theirs)), read) match
      case Some(Seq(b, o, t)) =>
        val r = Diff3.merge(b, o, t)
        Either.cond(r.isClean, r.text.getBytes(StandardCharsets.UTF_8), ConflictReason.Text)
      case _ =>
        Left(ConflictReason.Binary)

  /** The text of a conflict with git's markers, None unless both sides are text */
  def markedText(c: Conflict, read: WorkspaceEntry => Array[Byte]): Option[String] =
    if c.ours.isEmpty || c.theirs.isEmpty then
      None
    else
      textsOf(c.path, Seq(c.base, c.ours, c.theirs), read).collect { case Seq(b, o, t) =>
        Diff3.merge(b, o, t).text
      }

  // ---- A whole branch ----

  /** A branch at a version */
  case class Side(catalog: LogCatalog, seq: Long):
    lazy val view: CatalogView = catalog.at(seq)
    def label: String          = s"${catalog.branch}@${seq}"

  /** What names a workspace on every branch: the branch log and id it was created with */
  private[lstore] type Identity = (String, LogId)

  private case class Held(id: LogId, row: WorkspaceRow, schema: Option[String])

  // The live workspaces of a version by identity; one a merge created has its origin's
  private def workspacesOf(s: Side): Map[Identity, Held] =
    val v       = s.view
    val origins =
      v.merges.flatMap(_._2.relations).map(r => r.id -> (r.originBranch, r.origin)).toMap
    v.workspaces
      .map { (id, row) =>
        origins.getOrElse(id, (LogMerges.ownerOf(s.catalog, id.seq), id)) ->
          Held(id, row, row.schema.flatMap(v.schemaName))
      }
      .toMap

  /** Why the sides can't merge, whatever is resolved */
  private def failed(message: String): WvletLangException = StatusCode
    .INVALID_ARGUMENT
    .newException(message)

  /**
    * The tables `side` changed after version `since`, which both sides of the merge have: those
    * created, altered, written, or dropped. Earlier merges carried no table change, so this is what
    * changed since the merge base
    */
  private def changedTables(side: Side, since: Long): Seq[String] =
    val r = side.catalog.relations
    r.tables
      .entries
      .collect {
        case (id, vs)
            if vs.exists(v =>
              v.addedSeq <= side.seq &&
                (v.addedSeq > since || (v.removedSeq > since && v.removedSeq <= side.seq))
            ) || side.view.change(id).exists(_.lastChangeSeq > since) =>
          vs.last.row.name
      }
      .toSeq
      .distinct
      .sorted

  // The last version both branches' logs share: the fork where their lineages part
  private[lstore] def sharedSeq(a: Side, b: Side): Long =
    def upTo(s: Side): Map[String, Long] =
      s.catalog.lineage.filter(_.from < s.seq).map(r => r.branchId -> r.to.min(s.seq)).toMap
    val x = upTo(a)
    val y = upTo(b)
    x.flatMap((id, s) => y.get(id).map(_.min(s))).maxOption.getOrElse(0L)

  private def checkTables(source: Side, target: Side): Unit =
    val since = sharedSeq(source, target)
    Seq(source, target).foreach { s =>
      val changed = changedTables(s, since)
      if changed.nonEmpty then
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"Can't merge ${source.catalog.branch} into ${target.catalog.branch}: branch ${s
                .catalog
                .branch} changed ${changed
                .map(t => s"table ${t}")
                .mkString(", ")} after version ${since}. " + "Merges cover workspaces only"
          )
    }

  /** A merge computed at a version of its target */
  case class Plan(
      source: Side,
      target: Side,
      base: Option[Side],
      mergeFrom: MergeFrom,
      conflicts: Seq[Conflict],
      relations: Seq[RelationChange],
      paths: Seq[PathsChange],
      reused: Seq[CatalogCondition]
  ):
    /** The paths the merge puts or deletes */
    def changedPaths: Int =
      paths.map(p => p.puts.size + p.deletes.size).sum +
        relations
          .collect { case c: RelationChange.Create =>
            c.files.size
          }
          .sum

  enum RelationChange:
    case Drop(id: LogId)
    case Rename(id: LogId, name: String, schema: Option[String])
    case SetProperties(id: LogId, properties: Map[String, String])
    case Create(
        identity: (String, LogId),
        name: String,
        schema: Option[String],
        properties: Map[String, String],
        files: Seq[(String, WorkspaceEntry)]
    )

  /**
    * What changes in workspace `id`: `puts` by path, with the bytes of a new file, and `deletes`.
    * `touched` holds every path the source changed, the ones the commit rule covers
    */
  case class PathsChange(
      id: LogId,
      puts: Seq[(String, WorkspaceEntry, Option[Array[Byte]])],
      deletes: Seq[String],
      touched: Seq[String]
  )

  /** Reads the bytes of an entry's object */
  def reader(c: LogCatalog): WorkspaceEntry => Array[Byte] = LogWorkspaces.readEntry(c.database, _)

  // The retained version that holds the merge base's workspaces, Left with why it can't be read
  private def baseSide(
      source: Side,
      target: Side,
      branches: Seq[LogCatalog]
  ): Either[String, Option[Side]] =
    val byId                  = branches.map(b => b.branchId -> b).toMap
    def name(id: String)      = byId.get(id).map(_.branch).getOrElse(s"dropped branch ${id}")
    def at(c: (String, Long)) = s"${name(c._1)}@${c._2}"
    LogMerges.baseOf(source.catalog -> source.seq, target.catalog -> target.seq, branches) match
      case MergeBase.Empty =>
        Right(None)
      case MergeBase.CrissCross(cs) =>
        throw failed(
          s"Can't merge ${source.label} into ${target.label}: they were merged into each other " +
            s"crosswise, so they have several lowest common ancestors: ${cs.map(at).mkString(", ")}"
        )
      case MergeBase.Unknown(_) =>
        Left("the merge base may be in the log of a dropped branch")
      case MergeBase.At(id, seq) =>
        byId.get(id) match
          case None =>
            Left(s"the merge base, version ${seq} of a dropped branch, can't be read")
          case Some(c) =>
            val v     = c.at(seq)
            val floor = c.retention.floorOf(c.retentionKey)
            if c.latest.readable(seq) && v.workspaces.forall((w, _) => seq >= floor.of(w)) then
              Right(Some(Side(c, seq)))
            else
              Left(s"the merge base ${c.branch}@${seq} has expired")

  /** Whether `target` has every version `source` has */
  def isMerged(source: Side, target: Side): Boolean =
    val mine = LogMerges.clock(target.catalog, target.seq)
    LogMerges.clock(source.catalog, source.seq).forall((id, s) => s <= mine.getOrElse(id, 0L))

  /**
    * Computes the merge of `source` into `target` with the resolutions that still hold. Fails when
    * a side changed a table, the merge is criss-cross, or a workspace was dropped on one side and
    * changed on the other, renamed or set differently on both, or takes a name already used
    */
  def plan(source: Side, target: Side, resolutions: Resolutions = Map.empty): Plan =
    checkTables(source, target)
    // Before the retention checks: what they find retained was so at this time
    val readAt   = System.currentTimeMillis()
    val branches = CatalogExpiry.branchesOf(target.catalog, target.catalog.branches)
    val base     = baseSide(source, target, branches)
    val read     = reader(target.catalog)
    val sv       = source.view
    val tv       = target.view
    val ours     = workspacesOf(target)
    val theirs   = workspacesOf(source)
    val baseHeld = base.toOption.flatten.map(workspacesOf).getOrElse(Map.empty)
    theirs
      .values
      .foreach(h => CatalogExpiry.checkRetained(source.catalog, Some(h.id), source.seq, h.row.name))
    val mine = LogMerges.clock(target.catalog, target.seq)
    val hers = LogMerges.clock(source.catalog, source.seq)

    val relations = Seq.newBuilder[RelationChange]
    val changes   = Seq.newBuilder[PathsChange]
    val conflicts = Seq.newBuilder[Conflict]
    def entriesOf(side: Option[Side], h: Held): Iterator[(String, WorkspaceEntry)] = side
      .map(_.view.entries(h.id))
      .getOrElse(Iterator.empty)
    def nameOf(h: Held): String = h.schema.fold(h.row.name)(s => s"${s}.${h.row.name}")
    def changedSince(b: Held, s: Side, h: Held): Boolean =
      (b.row.name, b.schema, b.row.properties) !=
        (h.row.name, h.schema, h.row.properties) ||
        LogWorkspaces.diff(entriesOf(base.toOption.flatten, b), s.view.entries(h.id)).nonEmpty
    def droppedAndChanged(h: Held, droppedOn: Side, changedOn: Side) = failed(
      s"Workspace ${nameOf(h)} was dropped on ${droppedOn.catalog.branch} and changed on ${changedOn
          .catalog
          .branch}: drop it on both, or restore it, then merge again"
    )

    (ours.keySet ++ theirs.keySet)
      .toSeq
      .sortBy((b, id) => (b, id))
      .foreach { identity =>
        val (created, at) = (identity._1, identity._2.seq)
        (baseHeld.get(identity), ours.get(identity), theirs.get(identity)) match
          case (b, Some(o), Some(t)) =>
            relations ++= mergeRow(b, o, t)
            val (change, found) = mergePaths(
              o,
              nameOf(o),
              b.map(h => (p: String) => base.toOption.flatten.flatMap(_.view.entry(h.id, p)))
                .getOrElse(_ => None),
              if base.isRight then
                LogWorkspaces
                  .diff(
                    b.map(entriesOf(base.toOption.flatten, _)).getOrElse(Iterator.empty),
                    sv.entries(t.id)
                  )
                  .map(_.path)
              else
                LogWorkspaces.diff(tv.entries(o.id), sv.entries(t.id)).map(_.path)
              ,
              tv,
              p => sv.entry(t.id, p),
              base.isRight,
              resolutions,
              read
            )
            changes += change
            conflicts ++= found
          case (Some(b), Some(o), None) =>
            if changedSince(b, target, o) then
              throw droppedAndChanged(o, source, target)
            relations += RelationChange.Drop(o.id)
          case (Some(b), None, Some(t)) =>
            if changedSince(b, source, t) then
              throw droppedAndChanged(t, target, source)
          case (None, None, Some(t)) =>
            if base.isLeft && mine.getOrElse(created, 0L) >= at then
              throw droppedAndChanged(t, target, source)
            relations +=
              RelationChange.Create(
                identity,
                t.row.name,
                t.schema,
                t.row.properties,
                sv.entries(t.id).toSeq
              )
          case (None, Some(o), None) =>
            if base.isLeft && hers.getOrElse(created, 0L) >= at then
              throw droppedAndChanged(o, source, target)
          case _ =>
            ()
        end match
      }
    val rel = relations.result()
    checkNames(source, target, rel)
    val paths  = changes.result().filter(_.touched.nonEmpty)
    val reused = reusesOf(source, target, base.toOption.flatten, rel, paths, readAt)
    Plan(
      source,
      target,
      base.toOption.flatten,
      LogMerges.mergeFrom(
        source.catalog -> source.seq,
        target.catalog -> target.seq,
        base.toOption.flatten.map(b => LogMerges.ownerOf(b.catalog, b.seq) -> b.seq)
      ),
      conflicts.result(),
      rel,
      paths,
      reused
    )

  end plan

  // The change of a workspace's name, schema, and properties
  private def mergeRow(base: Option[Held], ours: Held, theirs: Held): Seq[RelationChange] =
    def differ(what: String) = failed(
      s"Workspace ${ours.row.name} has another ${what} on each branch: give it the same one on " +
        "both, then merge again"
    )
    val name = three(
      base.map(b => (b.row.name, b.schema)),
      Some((ours.row.name, ours.schema)),
      Some((theirs.row.name, theirs.schema))
    ).flatten.getOrElse(throw differ("name"))
    val set = theirs
      .row
      .properties
      .filter { (k, v) =>
        val o = ours.row.properties.get(k)
        three(base.flatMap(_.row.properties.get(k)), o, Some(v)) match
          case Some(merged) =>
            merged != o
          case None =>
            throw differ(s"property ${k}")
      }
    Option
      .when(name != (ours.row.name, ours.schema))(RelationChange.Rename(ours.id, name._1, name._2))
      .toSeq ++ Option.when(set.nonEmpty)(RelationChange.SetProperties(ours.id, set))

  // Merges the paths `touched` of workspace `w` of the target
  private def mergePaths(
      w: Held,
      name: String,
      base: String => Option[WorkspaceEntry],
      touched: Seq[String],
      target: CatalogView,
      theirs: String => Option[WorkspaceEntry],
      hasBase: Boolean,
      resolutions: Resolutions,
      read: WorkspaceEntry => Array[Byte]
  ): (PathsChange, Seq[Conflict]) =
    val puts      = mutable.TreeMap.empty[String, (WorkspaceEntry, Option[Array[Byte]])]
    val deletes   = mutable.TreeSet.empty[String]
    val conflicts = mutable.TreeMap.empty[String, Conflict]
    def apply(p: String, e: Option[WorkspaceEntry]): Unit =
      e match
        case Some(x) =>
          puts(p) = (x, None)
        case None if target.entry(w.id, p).isDefined =>
          deletes += p
        case None =>
          ()
    touched.foreach { p =>
      val b = base(p)
      val o = target.entry(w.id, p)
      val t = theirs(p)
      // A resolution decides the path while its sides are the same, also once nothing blocks it
      def sides = Conflict(w.id, name, p, ConflictReason.NoBase, b, o, t).sides
      resolutions.get((w.id, p)).filter(_._1 == sides).map(_._2) match
        case Some(Resolution.Ours) =>
          ()
        case Some(Resolution.Theirs) =>
          apply(p, t)
        case Some(Resolution.Base) =>
          if keyOf(b) != keyOf(o) then
            apply(p, b)
        case Some(Resolution.File(e)) =>
          apply(p, Some(e))
        case None =>
          val outcome =
            if hasBase then
              merge3(p, b, o, t, read)
            else
              Outcome.Conflict(ConflictReason.NoBase)
          outcome match
            case Outcome.Keep =>
              ()
            case Outcome.Take(e) =>
              apply(p, e)
            case Outcome.Write(bytes, e) =>
              puts(p) = (e, Some(bytes))
            case Outcome.Conflict(reason) =>
              conflicts(p) = Conflict(w.id, name, p, reason, b, o, t)
    }
    // A file can't sit where the merged tree has a folder, or under another file
    def stays(p: String): Boolean    = !deletes.contains(p) && target.entry(w.id, p).isDefined
    def isFile(p: String): Boolean   = puts.contains(p) || stays(p)
    def isFolder(p: String): Boolean =
      val prefix = s"${p}/"
      puts.rangeFrom(prefix).headOption.exists(_._1.startsWith(prefix)) ||
      target
        .entries(w.id, prefix)
        .takeWhile(_._1.startsWith(prefix))
        .exists((q, _) => !deletes.contains(q))
    def isBlocked(p: String): Boolean =
      val parts = p.split('/')
      isFolder(p) || (1 until parts.length).exists(n => isFile(parts.take(n).mkString("/")))
    puts
      .keys
      .toSeq
      .filter(p => target.entry(w.id, p).isEmpty && isBlocked(p))
      .foreach { p =>
        puts -= p
        conflicts(p) = Conflict(w.id, name, p, ConflictReason.Folder, base(p), None, theirs(p))
      }
    (
      PathsChange(
        w.id,
        puts
          .iterator
          .map { case (p, (e, bytes)) =>
            (p, e, bytes)
          }
          .toSeq,
        deletes.toSeq,
        touched
      ),
      conflicts.values.toSeq
    )

  end mergePaths

  // Every name the merge gives must be free in the target after its drops and renames
  private def checkNames(source: Side, target: Side, changes: Seq[RelationChange]): Unit =
    val v     = target.view
    val moved =
      changes
        .collect {
          case RelationChange.Drop(id) =>
            id
          case RelationChange.Rename(id, _, _) =>
            id
        }
        .toSet
    val used = mutable.Set.empty[(Option[String], String)]
    v.tables
      .foreach((id, t) =>
        if !moved(id) then
          used += ((t.schema.flatMap(v.schemaName), t.name))
      )
    v.workspaces
      .foreach((id, w) =>
        if !moved(id) then
          used += ((w.schema.flatMap(v.schemaName), w.name))
      )
    changes
      .collect {
        case RelationChange.Rename(_, name, schema) =>
          (schema, name)
        case c: RelationChange.Create =>
          (c.schema, c.name)
      }
      .foreach { n =>
        if !used.add(n) then
          throw failed(
            s"Can't merge ${source.catalog.branch} into ${target
                .catalog
                .branch}: both have their " +
              s"own table or workspace named ${n._1.fold("")(s => s"${s}.")}${n
                  ._2}. Rename one of them"
          )
      }

  end checkNames

  // The objects the merge names by reference, by the version that names them
  private def reusesOf(
      source: Side,
      target: Side,
      base: Option[Side],
      relations: Seq[RelationChange],
      paths: Seq[PathsChange],
      readAt: Long
  ): Seq[CatalogCondition] =
    def objects(s: Side, entries: Iterator[WorkspaceEntry]) =
      val paths = entries.map(_.objectPath).toSet
      Option.when(paths.nonEmpty)(
        ReusesObjects(s.catalog.branch, s.seq, readAt, paths.toSeq.sorted)
      )
    val created =
      relations
        .iterator
        .collect { case c: RelationChange.Create =>
          c.files.iterator.map(_._2)
        }
        .flatten
    val taken =
      paths
        .flatMap(
          _.puts
            .collect { case (_, e, None) =>
              e.objectPath
            }
        )
        .toSet
    val touched                               = paths.map(p => p.id -> p.touched)
    def of(s: Side): Iterator[WorkspaceEntry] =
      val ids = workspacesOf(s)
      workspacesOf(target)
        .iterator
        .flatMap { (identity, o) =>
          ids
            .get(identity)
            .iterator
            .flatMap(h =>
              touched
                .iterator
                .filter(_._1 == o.id)
                .flatMap(_._2)
                .flatMap(p => s.view.entry(h.id, p))
            )
        }
        .filter(e => taken.contains(e.objectPath))
    objects(source, created ++ of(source)).toSeq ++ objects(target, of(target)) ++
      base.flatMap(b => objects(b, of(b)))

  end reusesOf

  // ---- Commits ----

  enum Result:
    /** The target had every version of the source already */
    case UpToDate

    /** The merge is version `seq` of the target */
    case Merged(seq: Long, paths: Int)

    /** Nothing committed: these conflicts are left */
    case Conflicts(plan: Plan)

  /** How often a merge runs again when the target moves before it commits */
  private val maxAttempts = 20

  def defaultMessage(source: String, target: String): String =
    s"Merge branch '${source}' into ${target}"

  /**
    * Merges `source` into the head of `target` as transaction `mergeId`, again from the new head
    * whenever another commit changed a path the source changed, or another merge landed. The
    * transaction id makes it land at most once, also across processes
    */
  def run(
      source: Side,
      target: LogCatalog,
      mergeId: String,
      message: String,
      author: String,
      resolutions: Resolutions = Map.empty
  ): Result =
    var result: Option[Result] = None
    var attempt                = 0
    // The objects uploaded for a content, which a later attempt names again
    val uploaded = mutable.Map.empty[(LogId, String), String]
    while result.isEmpty do
      attempt += 1
      val head = Side(target, target.head)
      result = committedAs(target, mergeId).orElse {
        if isMerged(source, head) then
          Some(Result.UpToDate)
        else
          val p = plan(source, head, resolutions)
          if p.conflicts.nonEmpty then
            Some(Result.Conflicts(p))
          else
            commit(p, mergeId, message, author, uploaded) match
              case CommitResult.Committed(seq) =>
                Some(Result.Merged(seq, p.changedPaths))
              case CommitResult.Conflict(reason) =>
                if attempt < maxAttempts && target.head > head.seq then
                  committedAs(target, mergeId)
                else
                  throw StatusCode
                    .COMMIT_CONFLICT
                    .newException(s"Cannot commit the merge of ${source.label}: ${reason}")
              case CommitResult.Unknown(txId) =>
                Some(
                  committedAs(target, mergeId).getOrElse(
                    throw StatusCode
                      .UNEXPECTED_STATE
                      .newException(
                        s"The merge of ${source.label} (transaction ${txId}) may not have " +
                          "landed; run it again to see whether it did"
                      )
                  )
                )
      }
    end while
    result.get

  end run

  /**
    * The renames of `changes` so that each takes a name no workspace has then. Workspaces that swap
    * names go through a temporary one
    */
  private def renamesInOrder(
      target: CatalogView,
      changes: Seq[RelationChange]
  ): Seq[RelationChange.Rename] =
    val pending = mutable
      .LinkedHashMap
      .from(
        changes.collect { case r: RelationChange.Rename =>
          r.id -> r
        }
      )
    def nameOf(id: LogId) = target
      .workspace(id)
      .map(w => (w.schema.flatMap(target.schemaName), w.name))
    val held = mutable.Map.from(pending.keys.flatMap(id => nameOf(id).map(id -> _)))
    val out  = Seq.newBuilder[RelationChange.Rename]
    def emit(r: RelationChange.Rename): Unit =
      out += r
      held(r.id) = (r.schema, r.name)
    while pending.nonEmpty do
      pending.values.find(r => !held.exists((id, n) => id != r.id && n == (r.schema, r.name))) match
        case Some(r) =>
          emit(r)
          pending -= r.id
        case None =>
          val r = pending.values.head
          emit(new RelationChange.Rename(r.id, s"${r.name}__merge_${ULID.newULIDString}", r.schema))
    out.result()

  private[lstore] def committedAs(target: LogCatalog, mergeId: String): Option[Result] = target
    .latest
    .commit(mergeId)
    .map(c => Result.Merged(c.seq, 0))

  private def commit(
      p: Plan,
      txId: String,
      message: String,
      author: String,
      uploaded: mutable.Map[(LogId, String), String]
  ): CommitResult =
    val target  = p.target.catalog
    val v       = p.target.view
    val ops     = mutable.ArrayBuffer.empty[CatalogOp]
    val origins = mutable.ArrayBuffer.empty[MergedRelation]
    val schemas = mutable.Map.from(v.schemaRows.map((id, n) => n -> id))
    def schemaRef(name: Option[String]): Option[LogId] = name.map { n =>
      schemas.getOrElseUpdate(
        n, {
          ops += CreateSchema(n)
          LogId.created(ops.size - 1)
        }
      )
    }
    p.relations
      .collect { case RelationChange.Drop(id) =>
        ops += DropTable(id)
      }
    renamesInOrder(v, p.relations).foreach { r =>
      val ref = schemaRef(r.schema)
      ops += RenameTable(r.id, r.name, ref)
    }
    p.relations
      .foreach {
        case _: RelationChange.Drop | _: RelationChange.Rename =>
          ()
        case RelationChange.SetProperties(id, props) =>
          ops += SetProperties(id, props)
        case c: RelationChange.Create =>
          val ref = schemaRef(c.schema)
          val id  = LogId.created(ops.size)
          ops += CreateWorkspace(c.name, c.properties, ref)
          if c.files.nonEmpty then
            ops += PutFiles(id, c.files)
          origins += MergedRelation(c.identity._1, c.identity._2, id)
      }
    p.paths
      .foreach { c =>
        if c.deletes.nonEmpty then
          ops += DeleteFiles(c.id, c.deletes)
        val puts = c
          .puts
          .map {
            case (path, e, None) =>
              path -> e
            case (path, e, Some(bytes)) =>
              path -> upload(target, c.id, txId, path, bytes, e, uploaded)
          }
        if puts.nonEmpty then
          ops += PutFiles(c.id, puts)
      }
    ops += p.mergeFrom.copy(relations = origins.toSeq)
    ops += CommitMessage(message)
    val conditions =
      p.paths.map(c => NoPathChangeSince(c.id, p.target.seq, c.touched)) ++
        p.relations
          .collect { case RelationChange.Drop(id) =>
            NoPathChangeSince(id, p.target.seq, Seq("/"))
          } ++ p.reused
    target.commitAll(Seq(target.transaction(ops.toSeq, conditions, author, txId))).head

  end commit

  /**
    * Uploads a file of workspace `id` for the merge `mergeId`, and gives its entry with the
    * attributes of `like`. Each call uploads another object, so two processes that finish one merge
    * never overwrite each other's
    */
  private[lstore] def upload(
      c: LogCatalog,
      id: LogId,
      mergeId: String,
      path: String,
      bytes: Array[Byte],
      like: WorkspaceEntry,
      uploaded: mutable.Map[(LogId, String), String] = mutable.Map.empty
  ): WorkspaceEntry =
    val sha = Encoding.sha256(bytes)
    val ext = LogWorkspaces.extensionOf(path).fold("")(e => s".${e}")
    val obj = uploaded.getOrElseUpdate(
      (id, sha), {
        val rel = s"workspaces/${id}/${mergeId}-${ULID.newULIDString}${ext}"
        c.database.put(rel, bytes)
        rel
      }
    )
    like.copy(
      objectPath = obj,
      bytes = bytes.length.toLong,
      crc32 = LogFiles.checksum(bytes),
      sha256 = sha,
      offset = None
    )

end WorkspaceMerge
