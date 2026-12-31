/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Name
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.TableWriter.AlterOp
import wvlet.lang.engine.TableWriter.ColumnSpec
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException
import wvlet.uni.test.UniTest

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.Random

/**
  * Random histories of the real commands of [[LogWarehouse]] and [[TableWriter]], with rewrites,
  * compactions, expiry, truncation, and other writers' commands run between a command's storage
  * calls. Every retained version of every branch reads as a model that keeps plain rows in memory
  * says, which shares no code with the catalog
  */
class LogCommandHistoryTest extends UniTest:
  import LogCommandHistoryTest.*

  test("read every retained version as an in-memory model of the commands says") {
    val all      = seeds
    val total    = Stats()
    val failures = ConcurrentLinkedQueue[(Int, Throwable, String)]()
    TaskRunner.inParallel(TaskRunner.default, all.size) { i =>
      val w = new World(all(i), total)
      try
        w.run(30)
      catch
        case e: Throwable =>
          failures.add((all(i), e, w.trace.takeRight(60).mkString("\n")))
      finally
        w.close()
    }
    info(total.toString)
    val failed = failures.asScala.toSeq.sortBy(_._1)
    failed.foreach((seed, e, _) => warn(s"seed ${seed}: ${e.getMessage}"))
    failed
      .headOption
      .foreach((seed, e, trace) => throw AssertionError(s"seed ${seed}: ${e}\n${trace}", e))
    if all.size >= 16 then
      // Every kind of command commits, some while something else runs between its storage calls
      total.neverCommitted shouldBe Nil
      (total.disturbed.get > all.size && total.checked.get > 100 * all.size) shouldBe true
      (total.eachChange.get > all.size) shouldBe true
  }

end LogCommandHistoryTest

object LogCommandHistoryTest:
  /**
    * The histories a run replays: 16, or those of `LSTORE_HISTORY_SEEDS`, such as `0-4999` or
    * `7,12`
    */
  def seeds: IndexedSeq[Int] =
    sys.env.get("LSTORE_HISTORY_SEEDS") match
      case Some(ranges) =>
        ranges
          .split(",")
          .toIndexedSeq
          .flatMap { r =>
            val bounds = r.split("-").map(_.toInt)
            bounds.head to bounds.last
          }
      case None =>
        0 until 16

  // ---- The model: tables as plain rows ----

  /** A column by its identity, which a rename keeps and a new column of the same name doesn't */
  private case class Col(id: Int, name: String)

  private val K = Col(1, "k")
  private val V = Col(2, "v")

  /** The values of a row by column id; a column without one is null */
  private type Row = Map[Int, Long]

  /** `uid` stays with the table through renames, replaces, drops, and restores */
  private case class Table(uid: Int, cols: Vector[Col], rows: Vector[Row]):
    def content: (Seq[String], Seq[String]) = (
      cols.map(_.name),
      rows.map(r => cols.map(c => r.get(c.id).fold("null")(_.toString)).mkString(",")).sorted
    )

    /** How often each (k, v) occurs */
    def pairs: Map[(Long, Long), Int] = rows.groupMapReduce(r => (r(K.id), r(V.id)))(_ => 1)(_ + _)

  /** `table` as it was at version `last`, before a drop of `name` */
  private case class Drop(name: String, last: Long, table: Table)

  private case class State(
      tables: Map[String, Table] = Map.empty,
      snapshots: Map[String, Long] = Map.empty,
      drops: Vector[Drop] = Vector.empty
  ):
    def put(name: String, t: Table): State = copy(tables = tables + (name -> t))

    /**
      * Changes table `t`, whatever its name now: a commit names tables by id. Without it, the
      * command found another table of the name `n`, or changes nothing
      */
    def change(n: String, t: Table)(f: Table => Table): State =
      if !tables.values.exists(_.uid == t.uid) && !tables.contains(n) && f(t) == t then
        this
      else
        val (m, x) = named(n, t)
        put(m, f(x))

    def rows(n: String, t: Table)(f: Vector[Row] => Vector[Row]): State =
      change(n, t)(x => x.copy(rows = f(x.rows)))

    def named(n: String, t: Table): (String, Table) = tables
      .find(_._2.uid == t.uid)
      .orElse(tables.get(n).map(n -> _))
      .getOrElse(throw AssertionError(s"committed on table ${n} (${t.uid}), which is gone"))

  private class Branch(val name: String, val parent: Option[String]):
    val versions = mutable.TreeMap.empty[Long, State]
    // Versions from here on may not expire yet, by the policies of the passes so far
    var floor: Long   = 0L
    def head: Long    = versions.lastKey
    def latest: State = versions(head)

  // What a commit at a version makes of the state before it
  private type Effect = (Long, State) => State

  /**
    * `run` runs the command; `then_` follows its success; `reads` are old versions it names.
    * `other` is its effect when it read its base after another command, where that differs, and
    * `renamed` when another command gave the name it writes to another table before. With
    * `readsLog`, it needs the log since the version it names, which truncation may have deleted
    */
  private case class Command(
      kind: String,
      text: String,
      run: () => Unit,
      effect: Effect = (_, s) => s,
      then_ : () => Unit = () => (),
      reads: Seq[(Int, Long)] = Nil,
      other: Option[Effect] = None,
      renamed: Option[Effect] = None,
      readsLog: Boolean = false
  )

  private class Stats:
    val disturbed = AtomicInteger()
    val checked   = AtomicInteger()
    // Comparisons of the changes of each transaction, not of their net effect
    val eachChange        = AtomicInteger()
    private val committed = java.util.concurrent.ConcurrentHashMap[String, Integer]()
    private val refused   = java.util.concurrent.ConcurrentHashMap[String, Integer]()

    def commit(kind: String): Unit =
      committed.merge(kind, 1, _ + _)
      ()

    def refuse(kind: String, why: String): Unit =
      refused.merge(s"${kind} ${why}", 1, _ + _)
      ()

    def neverCommitted: Seq[String] = Kinds.filterNot(committed.containsKey)

    override def toString: String =
      s"${checked} reads checked, ${eachChange} by each change, ${disturbed} commands disturbed; committed " +
        s"${java.util.TreeMap(committed)}; refused ${java.util.TreeMap(refused)}"

  private val Kinds = Seq(
    "save",
    "save own",
    "append",
    "add files",
    "upsert",
    "upsert own",
    "merge-on-read",
    "delete",
    "delete all",
    "add column",
    "drop column",
    "rename column",
    "rename",
    "drop",
    "restore",
    "restore dropped",
    "clone",
    "snapshot",
    "branch",
    "drop branch",
    "use branch",
    "transaction",
    "retention"
  )

  // What a command may be refused with when others ran between its storage calls
  private val Refusals = Set(
    StatusCode.COMMIT_CONFLICT,
    StatusCode.VERSION_EXPIRED,
    StatusCode.TABLE_NOT_FOUND,
    StatusCode.TABLE_ALREADY_EXISTS
  )

  // The branch that it names was dropped, or got a child
  private val RefusalsOf = Map(
    "use branch"  -> Set(StatusCode.INVALID_ARGUMENT),
    "drop branch" -> Set(StatusCode.INVALID_ARGUMENT)
  )

  // Another command took the name after this one found it free
  private def isTakenName(e: WvletLangException): Boolean =
    e.statusCode == StatusCode.INVALID_ARGUMENT && e.getMessage.contains(" has the name '")

  private val RewriteRefusals = Set(StatusCode.COMMIT_CONFLICT, StatusCode.TABLE_NOT_FOUND)

  private def isMissingFile(e: Throwable): Boolean = Iterator
    .iterate(e)(_.getCause)
    .takeWhile(_ != null)
    .exists {
      case _: java.nio.file.NoSuchFileException | _: java.io.FileNotFoundException =>
        true
      case s: StorageException =>
        s.isNotFound
      case w: WvletLangException =>
        w.statusCode == StatusCode.UNEXPECTED_STATE && w.getMessage.contains(" is missing")
      case _ =>
        false
    }

  private val Day = 24L * 3600 * 1000

  private class World(seed: Int, stats: Stats):
    private val rnd   = Random(seed)
    val trace         = mutable.ArrayBuffer.empty[String]
    private val local = seed % 5 == 0
    private val root  =
      if local then
        s"target/lstore-history/${seed}-${System.nanoTime()}"
      else
        s"s3://lstore-history-${seed}/db"

    if !local then
      LogDatabases.setStore(s"s3://lstore-history-${seed}", MemoryObjectStore())

    LogWarehouse.create(root)

    // MPC1 files, which nothing the histories do may delete
    // Draws of their own, so that the seeds keep the histories they had
    private val files         = Random(seed)
    private val own           = Random(seed)
    private val external      = s"s3://lstore-history-external-${seed}/${System.nanoTime()}"
    private val externalStore = MemoryObjectStore()
    private val externalFiles = mutable.ArrayBuffer.empty[String]
    ObjectDatabases.register(external, externalStore, StoreAccess())

    private val branches = mutable.LinkedHashMap("main" -> Branch("main", None))
    branches("main").versions(0L) = State()
    // Tables whose own retention may expire any version but the latest
    private val shortLived = mutable.Set.empty[Int]
    // Drops that a pass may have made unrestorable
    private val lostDrops = mutable.Set.empty[(Int, Long)]
    private var ids       = 10
    // Whether a pass ran inside the command that runs now
    private var expiredInside = false
    // Whether a pass truncated the log
    private var truncated = false
    // Whether a command is suspended
    private var running = false

    private def nextId(): Int =
      ids += 1
      ids

    private def pick[A](xs: Iterable[A]): A = xs.iterator.drop(rnd.nextInt(xs.size)).next()

    private def open(storage: LogStorage): LogWarehouse =
      new LogWarehouse(
        root,
        LogCatalog.open(storage),
        maxInlineFileBytes =
          if seed % 2 == 0 then
            0
          else
            LogWarehouse.DefaultMaxInlineFileBytes
      )

    /** A process: its own catalog, engine, and registered tables */
    private class Session:
      val storage = InterruptedStorage(LogDatabases.storage(root))
      val w       = open(storage)
      val engine  = WvletEngine()
      val writer  = TableWriter(engine, n => Option.when(!n.startsWith("src"))(w))
      w.tables.foreach(engine.catalog.register)

      def model: Branch = branches(w.branch)

      // As a runner session registers what a command of the warehouse returns
      def register(t: TableSource): Unit =
        writer.forgetSpec(t.name)
        engine.catalog.register(t)

      def restore(name: String, v: Option[Long], as: Option[String]): Unit =
        val (t, freed) = w.restoreTable(name, v, as)
        freed.foreach(drop)
        register(t)

      private def drop(name: String): Unit =
        engine.catalog.drop(name)
        writer.forgetSpec(name)

      def refresh(): Unit =
        val (changed, dropped) = w.refresh()
        dropped.foreach(drop)
        changed.foreach(register)

      def use(branch: String): Unit =
        w.useBranch(branch).foreach(drop)
        w.tables.foreach(register)

    end Session

    private val sessions    = Array(Session(), Session())
    private var maintenance = Session()
    // Reads heads only
    private var observer = LogCatalog.open(LogDatabases.storage(root))

    private def reopened(s: Session): Session =
      val n = Session()
      n.use(s.w.branch)
      n

    def close(): Unit =
      if local then
        val walk = java.nio.file.Files.walk(java.nio.file.Paths.get(root))
        try walk.sorted(java.util.Comparator.reverseOrder()).forEach(java.nio.file.Files.delete(_))
        finally walk.close()
      else
        LogDatabases.setStore(s"s3://lstore-history-${seed}", MemoryObjectStore())

    // ---- The model's versions ----

    /**
      * Takes in the versions committed since the last call. The first new one of `branch` is that
      * of `command`, and the others change no rows. Returns whether `branch` had a new one
      */
    private def absorb(branch: String, command: Option[Command]): Boolean =
      var applied = false
      branches
        .values
        .foreach { b =>
          val head = observer.onBranch(b.name).head
          ((b.head + 1) to head).foreach { v =>
            namesNow = observer.onBranch(b.name).at(v).tables.map(_._2.name).toSet
            val before = b.latest
            b.versions(v) =
              command match
                case Some(c) if b.name == branch && !applied =>
                  applied = true
                  (c.effect +: (c.other.toSeq ++ c.renamed)).map(_(v, before)).distinct match
                    case Seq(one) =>
                      one
                    case either =>
                      either.find(reads(b.name, v, _)).getOrElse(either.head)
                case _ =>
                  before
          }
        }
      applied

    // Whether version `v` reads as `st`
    private def reads(branch: String, v: Long, st: State): Boolean =
      val w = open(LogDatabases.storage(root))
      w.useBranch(branch)
      st.tables
        .forall { (n, t) =>
          try
            contentOf(w.tableAtVersion(n, v, "at")) == t.content
          catch
            case _: WvletLangException =>
              false
        }

    // The tables' names at the version `absorb` takes in, to tell which of two orders happened
    private var namesNow = Set.empty[String]

    private def mayExpire(b: Branch, uid: Int, v: Long): Boolean =
      v != b.head && !b.latest.snapshots.values.exists(_ == v) &&
        (v < b.floor || shortLived.contains(uid))

    // ---- Commands ----

    private val ks = 6

    private def rowsOf(cols: Vector[Col], n: Int, distinctKeys: Boolean = false): Vector[Row] =
      val keys =
        if distinctKeys then
          rnd.shuffle((0 until ks).toList).take(n)
        else
          List.fill(n)(rnd.nextInt(ks))
      keys
        .map(k => cols.map(c => c.id -> rnd.nextInt(100).toLong).toMap + (K.id -> k.toLong))
        .toVector

    private def batchOf(cols: Vector[Col], rows: Vector[Row]): Seq[Batch] = Seq(
      Batch(
        cols.map(c => Vec.fromValues(PType.Int64, rows.map(r => r.getOrElse(c.id, null)))).toArray,
        rows.size
      )
    )

    private def schemaOf(cols: Vector[Col]): Schema = Schema(
      cols.map(c => Field(c.name, PType.Int64))
    )

    private def scan(name: String, cols: Vector[Col]): Relation =
      val types = cols.map(c => NamedType(Name.termName(c.name), PType.Int64.toDataType)).toList
      TableScan(TableName(name), SchemaType(None, Name.typeName(name), types), types, NoSpan)

    // A query that gives `rows`
    private def query(s: Session, cols: Vector[Col], rows: Vector[Row]): Relation =
      s.engine.catalog.register(MemTable("src", schemaOf(cols), batchOf(cols, rows)))
      scan("src", cols)

    private given Context = Context.NoContext

    private def name(): String = s"t${1 + rnd.nextInt(5)}"

    private def freeName(view: State): Option[String] = (1 to 5)
      .map(i => s"t${i}")
      .filterNot(view.tables.contains) match
      case Seq() =>
        None
      case ns =>
        Some(pick(ns))

    private def save(s: Session, view: State): Command =
      val n    = name()
      val old  = view.tables.get(n)
      val cols =
        if rnd.nextInt(3) == 0 then
          Vector(K, V, Col(nextId(), s"x${ids}"))
        else
          Vector(K, V)
      val rows = rowsOf(cols, rnd.nextInt(5))
      val uid  = nextId()
      if old.isDefined && own.nextInt(3) == 0 then
        saveOwn(s, n, old.get)
      else
        saveRows(s, n, old, cols, rows, uid)

    // Saves some rows of table `n` to itself
    private def saveOwn(s: Session, n: String, t: Table): Command =
      val below = own.nextInt(ks + 1)
      val cond  = LessThan(
        UnquotedIdentifier("k", NoSpan),
        LongLiteral(below, below.toString, NoSpan),
        NoSpan
      )
      Command(
        "save own",
        s"from ${n} where ${cond} save to ${n}",
        () => s.writer.saveTo(n, Filter(scan(n, t.cols), cond, NoSpan)),
        (_, st) => st.rows(n, t)(_.filter(r => r(K.id) < below))
      )

    // Adds 1 to `v` of every row of table `n`, whose keys are distinct, by a keyed append of itself
    private def upsertOwn(s: Session, n: String, t: Table): Command =
      val keys              = t.rows.map(_(K.id)).toSet
      def next(r: Row): Row = r + (V.id -> (r(V.id) + 1))
      val v                 = UnquotedIdentifier("v", NoSpan)
      val one               = LongLiteral(1, "1", NoSpan)
      val items             =
        t.cols
          .map { c =>
            val x = UnquotedIdentifier(c.name, NoSpan)
            if c == V then
              SingleColumn(x, ArithmeticBinaryExpr(BinaryExprType.Add, v, one, NoSpan), NoSpan)
            else
              SingleColumn(x, x, NoSpan)
          }
          .toList
      Command(
        "upsert own",
        s"from ${n} add v: v + 1 append to ${n} on k",
        () => s.writer.appendTo(n, Project(scan(n, t.cols), items, NoSpan), keys = Seq("k")),
        (_, st) =>
          st.rows(n, t) { now =>
            val (read, others) = now.partition(r => keys(r(K.id)))
            if read.toSet != t.rows.toSet || read.size != t.rows.size then
              throw AssertionError(s"${n} was updated from ${t.rows}, but had ${read}")
            read.map(next) ++ others
          }
      )

    private def saveRows(
        s: Session,
        n: String,
        old: Option[Table],
        cols: Vector[Col],
        rows: Vector[Row],
        uid: Int
    ): Command = Command(
      "save",
      s"save to ${n} ${rows.size} rows",
      () => s.writer.saveTo(n, query(s, cols, rows)),
      (_, st) =>
        old.flatMap(o => st.tables.find(_._2.uid == o.uid)) match
          // Renamed before this command read its base, so it made a table of the name again
          case Some((m, _)) if m != n && !st.tables.contains(n) && namesNow(n) =>
            st.put(n, Table(uid, cols, rows))
          case Some((m, t)) =>
            st.put(m, Table(t.uid, cols, rows))
          case None =>
            st.put(n, Table(st.tables.get(n).fold(uid)(_.uid), cols, rows))
      ,
      // Without a change of the columns it read, it keeps a concurrent one
      other = old
        .filter(_.cols == cols)
        .map(o =>
          (_, st) =>
            st.tables
              .find(_._2.uid == o.uid)
              .fold(st)((m, t) => st.put(m, Table(t.uid, t.cols, rows)))
        ),
      renamed = Some((_, st) =>
        st.tables
          .get(n)
          .filterNot(now => old.exists(_.uid == now.uid))
          .fold(st)(now => st.put(n, Table(now.uid, cols, rows)))
      )
    )

    end saveRows

    // Adds an MPC1 file of `rows` to table `n`, without some column, which then reads as NULL
    private def addFile(s: Session, n: String, t: Table, rows: Vector[Row]): Command =
      val cols  = t.cols.filter(c => c == K || c == V || files.nextInt(3) > 0)
      val path  = s"${external}/${externalFiles.size}.mpc1"
      val bytes = Mpc1TestFiles.bytes(cols.map(_.name), rows.map(r => cols.map(c => r(c.id))))
      externalStore.put(ObjectUri.parse(path), bytes, "application/octet-stream")
      externalFiles += path
      val ids   = cols.map(_.id).toSet
      val added = rows.map(_.filter((id, _) => ids(id)))
      Command(
        "add files",
        s"add ${path} of ${rows.size} rows to ${n}",
        () =>
          s.w.addFiles(n, path)
          s.refresh()
        ,
        (_, st) => st.rows(n, t)(_ ++ added)
      )

    // A command on table `n`, with columns `cols`
    private def write(s: Session, n: String, t: Table, inBlock: Boolean = false): Command =
      val cols = t.cols
      rnd.nextInt(12) match
        case 0 | 1 | 2 =>
          val rows = rowsOf(cols, 1 + rnd.nextInt(4))
          if !inBlock && files.nextInt(3) == 0 then
            addFile(s, n, t, rows)
          else
            Command(
              "append",
              s"append ${rows.size} rows to ${n}",
              () => s.writer.appendTo(n, query(s, cols, rows)),
              (_, st) => st.rows(n, t)(_ ++ rows)
            )
        case 3 | 4 =>
          val rows = rowsOf(cols, 1 + rnd.nextInt(3), distinctKeys = true)
          val byK  = rows.map(r => r(K.id) -> r).toMap
          if own.nextBoolean() && t.rows.nonEmpty &&
            t.rows.map(_(K.id)).distinct == t.rows.map(_(K.id))
          then
            upsertOwn(s, n, t)
          else
            Command(
              "upsert",
              s"append ${rows.size} rows to ${n} on k",
              () => s.writer.appendTo(n, query(s, cols, rows), keys = Seq("k")),
              (_, st) =>
                st.rows(n, t) { old =>
                  val found = old.map(_(K.id)).toSet
                  old.map(r => byK.getOrElse(r(K.id), r)) ++ rows.filterNot(r => found(r(K.id)))
                }
            )
        case 5 | 6 =>
          val keys = rnd.shuffle((0 until ks).toList).take(1 + rnd.nextInt(2)).map(_.toLong)
          val rows = rowsOf(cols, 3)
            .zip(keys)
            .map((r, k) => r + (K.id -> k))
            .filter(_ => rnd.nextBoolean())
          Command(
            "merge-on-read",
            s"upsert keys ${keys} of ${n} with ${rows.size} rows",
            () =>
              s.register(
                s.w
                  .upsertByKey(
                    n,
                    schemaOf(cols),
                    Seq("k"),
                    Seq(Batch(Array(Vec.fromValues(PType.Int64, keys)), keys.size)),
                    batchOf(cols, rows)
                  )
              ),
            (_, st) => st.rows(n, t)(_.filterNot(r => keys.contains(r(K.id))) ++ rows)
          )
        case 7 | 8 =>
          val k     = rnd.nextInt(ks)
          val below = rnd.nextBoolean()
          val key   = UnquotedIdentifier("k", NoSpan)
          val at    = LongLiteral(k, k.toString, NoSpan)
          val cond  =
            if below then
              LessThan(key, at, NoSpan)
            else
              Eq(key, at, NoSpan)
          def gone(r: Row): Boolean =
            if below then
              r(K.id) < k
            else
              r(K.id) == k
          Command(
            "delete",
            s"delete from ${n} where ${cond}",
            () => s.writer.delete(n, Filter(scan(n, cols), cond, NoSpan)),
            (_, st) => st.rows(n, t)(_.filterNot(gone))
          )
        case 9 =>
          Command(
            "delete all",
            s"delete from ${n}",
            () => s.writer.delete(n, scan(n, cols)),
            (_, st) => st.rows(n, t)(_ => Vector.empty)
          )
        case _ =>
          alter(s, n, t)
      end match

    end write

    private def alter(s: Session, n: String, t: Table): Command =
      def columns(kind: String, op: AlterOp)(f: Vector[Col] => Vector[Col]): Command = Command(
        kind,
        s"alter table ${n}: ${op}",
        () => s.writer.alterTable(n, Seq(op)),
        (_, st) => st.change(n, t)(x => x.copy(cols = f(x.cols)))
      )
      t.cols.drop(2) match
        case extra if extra.nonEmpty && rnd.nextInt(3) > 0 =>
          val c = pick(extra)
          if rnd.nextBoolean() then
            columns("drop column", AlterOp.DropColumn(c.name))(_.filterNot(_.id == c.id))
          else
            val to = s"y${nextId()}"
            columns("rename column", AlterOp.RenameColumn(c.name, to))(
              _.map(x =>
                if x.id == c.id then
                  x.copy(name = to)
                else
                  x
              )
            )
        case _ =>
          val c = Col(nextId(), s"x${ids}")
          columns("add column", AlterOp.AddColumn(ColumnSpec(c.name, PType.Int64)))(_ :+ c)

    end alter

    private def restoreAs(uid: Int, name: String, t: Table): Effect =
      (_, st) =>
        st.copy(
          tables = st.tables.filterNot(_._2.uid == uid) + (name -> t),
          drops = st.drops.filterNot(_.table.uid == uid)
        )

    private def clone(s: Session, b: Branch, view: State): Option[Command] =
      val (v, st) = pick(b.versions)
      freeName(view)
        .filter(_ => st.tables.nonEmpty)
        .map { to =>
          val (n, t) = pick(st.tables)
          val uid    = nextId()
          Command(
            "clone",
            s"clone ${n} at ${v} as ${to}",
            () =>
              // With the source's properties, so with its retention
              if shortLived(t.uid) then
                shortLived += uid
              s.register(s.w.cloneTable(to, n, Some(v)))
            ,
            (_, st) => st.put(to, t.copy(uid = uid)),
            reads = Seq(t.uid -> v)
          )
        }

    private def transaction(s: Session, b: Branch): Command =
      val base     = b.latest
      val effects  = mutable.ArrayBuffer.empty[Effect]
      val commands = mutable.ArrayBuffer.empty[Command]
      var view     = base
      (1 to 2 + rnd.nextInt(2)).foreach { _ =>
        val c =
          rnd.nextInt(5) match
            case 0 =>
              save(s, view)
            case 1 =>
              clone(s, b, view).getOrElse(save(s, view))
            case _ if view.tables.nonEmpty =>
              val (n, t) = pick(view.tables)
              // A block can't add a delete file after data files of the same table
              Iterator
                .continually(write(s, n, t, inBlock = true))
                .find(_.kind != "merge-on-read")
                .get
            case _ =>
              save(s, view)
        commands += c
        view = c.effect(b.head + 1, view)
      }
      // The rows of each query are registered as `src` when it is made, so make them again
      Command(
        "transaction",
        commands.map(_.text).mkString("transaction { ", "; ", " }"),
        () =>
          s.w.beginTransaction()
          var done = false
          try
            commands.foreach(_.run())
            done = true
            s.w.endTransaction(publish = true)
          finally
            if !done then
              s.w.endTransaction(publish = false)
        ,
        (v, st) => commands.foldLeft(st)((x, c) => c.effect(v, x)),
        reads = commands.flatMap(_.reads).toSeq,
        other =
          Option.when(commands.exists(_.other.isDefined))((v, st) =>
            commands.foldLeft(st)((x, c) => c.other.getOrElse(c.effect)(v, x))
          )
      )

    end transaction

    private def command(s: Session): Command =
      val b    = s.model
      val view = b.latest
      def some = Option.when(view.tables.nonEmpty)(pick(view.tables))
      val c    =
        rnd.nextInt(34) match
          case 0 | 1 =>
            freeName(view).flatMap(to =>
              some.map((n, t) =>
                Command(
                  "rename",
                  s"rename ${n} to ${to}",
                  () => s.writer.alterTable(n, Seq(AlterOp.RenameTable(to))),
                  (_, st) =>
                    val (m, x) = st.named(n, t)
                    st.copy(tables = st.tables - m + (to -> x))
                )
              )
            )
          case 2 | 3 =>
            some.map((n, t) =>
              Command(
                "drop",
                s"drop ${n}",
                () => s.writer.dropTable(n),
                (v, st) =>
                  val (m, x) = st.named(n, t)
                  st.copy(tables = st.tables - m, drops = st.drops :+ Drop(m, v - 1, x))
              )
            )
          case 4 | 5 | 6 | 7 =>
            val (v, st) = pick(b.versions)
            Option.when(st.tables.nonEmpty) {
              val (n, t) = pick(st.tables)
              val as     =
                if view.tables.get(n).forall(_.uid == t.uid) && rnd.nextBoolean() then
                  None
                else
                  freeName(view)
              if as.isEmpty && view.tables.get(n).exists(_.uid != t.uid) then
                save(s, view)
              else
                Command(
                  "restore",
                  s"restore ${n} at ${v} as ${as}",
                  () => s.restore(n, Some(v), as),
                  restoreAs(t.uid, as.getOrElse(n), t),
                  reads = Seq(t.uid -> v),
                  readsLog = !view.tables.values.exists(_.uid == t.uid)
                )
            }
          case 8 | 9 if view.drops.nonEmpty =>
            val n  = pick(view.drops).name
            val d  = view.drops.filter(_.name == n).last
            val as =
              if view.tables.contains(n) then
                freeName(view)
              else
                None
            Option.when(as.isDefined || !view.tables.contains(n))(
              Command(
                "restore dropped",
                s"restore dropped ${n} as ${as}",
                () => s.restore(n, None, as),
                // Another restore of the table may have committed first, and changes after it: this
                // one gives it the name and keeps its rows
                (v, st) =>
                  val now = st.tables.values.find(_.uid == d.table.uid).getOrElse(d.table)
                  restoreAs(d.table.uid, as.getOrElse(n), now)(v, st)
                ,
                reads = Seq(d.table.uid -> d.last),
                other = Some(restoreAs(d.table.uid, as.getOrElse(n), d.table))
              )
            )
          case 10 | 11 | 12 =>
            clone(s, b, view)
          case 13 =>
            val n  = s"s${nextId()}"
            val at = b.head
            Some(
              Command(
                "snapshot",
                s"snapshot ${n} at ${at}",
                () => s.w.createSnapshot(n),
                (_, st) => st.copy(snapshots = st.snapshots + (n -> at)),
                reads = view.tables.values.map(_.uid -> at).toSeq
              )
            )
          case 14 | 15 if branches.size < 4 =>
            val n       = s"b${nextId()}"
            val (at, _) =
              if rnd.nextBoolean() then
                b.versions.last
              else
                pick(b.versions)
            Some(
              Command(
                "branch",
                s"create branch ${n} at ${at}",
                () => s.w.catalog.createBranch(n, Some(at)),
                then_ =
                  () =>
                    val x = Branch(n, Some(b.name))
                    x.versions ++= b.versions.rangeTo(at)
                    x.floor = b.floor.min(at)
                    branches(n) = x
                    lostDrops ++= x.latest.drops.map(d => d.table.uid -> d.last)
                ,
                reads = (0, at) +: b.versions(at).tables.values.map(_.uid -> at).toSeq,
                readsLog = at < b.head
              )
            )
          case 16 =>
            branches
              .values
              .find(x =>
                x.name != "main" && !branches.values.exists(_.parent.contains(x.name)) &&
                  !(maintenance +: sessions.toSeq).exists(_.w.branch == x.name)
              )
              .map(x =>
                Command(
                  "drop branch",
                  s"drop branch ${x.name}",
                  () =>
                    s.w.catalog.dropBranch(x.name)
                    branches -= x.name
                )
              )
          case 17 | 18 =>
            val to = pick(branches.keys)
            Some(Command("use branch", s"use branch ${to}", () => s.use(to)))
          case 19 | 20 | 21 =>
            Some(transaction(s, b))
          case 22 =>
            some.map((n, t) =>
              Command(
                "retention",
                s"retention of ${n}: 1 version",
                () =>
                  shortLived += t.uid
                  s.w.setRetention(Some(n), Some(0.0), Some(1))
              )
            )
          case 23 | 24 =>
            None
          case _ =>
            some.map((n, t) => write(s, n, t))
      c.getOrElse(save(s, view))

    end command

    // ---- Running them ----

    private def refusal(e: Throwable, c: Command, b: Branch, disturbed: Boolean): Option[String] =
      e match
        case w: WvletLangException =>
          val expired = c
            .reads
            .exists((uid, v) =>
              mayExpire(b, uid, v) || lostDrops((uid, v)) || v < b.floor || shortLived(uid)
            )
          val expected =
            w.statusCode match
              case StatusCode.VERSION_EXPIRED if c.readsLog && truncated =>
                true
              case StatusCode.VERSION_EXPIRED | StatusCode.TABLE_NOT_FOUND if expired =>
                true
              case code =>
                disturbed && (
                  (Refusals ++ RefusalsOf.getOrElse(c.kind, Set.empty)).contains(code) ||
                    isTakenName(w)
                )
          Option.when(expected || expiredInside && isMissingFile(e))(w.statusCode.toString)
        case _ if expiredInside && isMissingFile(e) =>
          // It read files of its base version, which a pass expired
          Some(e.getClass.getSimpleName)
        case _ =>
          None

    // Runs a command of `s`, with `inside` before one of its storage calls
    private def execute(s: Session, inside: Option[() => Unit]): Unit =
      s.refresh()
      val c      = command(s)
      val branch = s.w.branch
      val b      = s.model
      val before = expiredInside
      expiredInside = false
      trace +=
        s"${branch}@${b.head}: ${c.text}${
            if inside.isDefined then
              " {"
            else
              ""
          }"
      val start     = b.head
      var applied   = false
      var disturbed = false
      inside.foreach { body =>
        s.storage
          .arm(1 + rnd.nextInt(24)) {
            applied = absorb(branch, Some(c))
            disturbed = true
            running = true
            try body()
            finally running = false
          }
      }
      val failure =
        try
          c.run()
          None
        catch
          case e: Throwable =>
            Some(e)
        finally
          s.storage.disarm()
      if disturbed then
        stats.disturbed.incrementAndGet()
      failure match
        case None =>
          applied =
            absorb(
              branch,
              if applied then
                None
              else
                Some(c)
            ) || applied
          if !applied then
            // It read one version, and other sessions may have committed after it
            def contents(st: State) = st.tables.view.mapValues(_.content).toMap
            def changed(v: Long) = contents(c.effect(v, b.versions(v))) -> contents(b.versions(v))
            if !(start to b.head).exists(v => changed(v)._1 == changed(v)._2) then
              val (now, before) = changed(b.head)
              now shouldBeSame before
          c.then_()
          stats.commit(c.kind)
          trace +=
            s"  -> ${branch}@${b.head}${
                if applied then
                  ""
                else
                  " (nothing to commit)"
              }"
        case Some(e) =>
          refusal(e, c, b, disturbed) match
            case Some(why) if !applied =>
              stats.refuse(c.kind, why)
              trace += s"  -> refused: ${e.getMessage}"
              if absorb(branch, None) then
                throw AssertionError("a refused command committed", e)
            case _ =>
              throw AssertionError(s"${c.text} failed (committed: ${applied}): ${e}", e)
      end match
      expiredInside |= before
    end execute

    extension [A](a: A)
      private def shouldBeSame(b: A): Unit =
        if a != b then
          throw AssertionError(s"expected ${b} but got ${a}")

    // A rewrite, compaction, or expiry pass, with `inside` before one of its storage calls
    private def maintain(inside: Option[() => Unit]): Unit =
      val m = maintenance
      m.use(pick(branches.keys))
      m.refresh()
      absorb(m.w.branch, None)
      inside.foreach(body =>
        m.storage
          .arm(1 + rnd.nextInt(24)) {
            // A rewrite may have committed already
            absorb(m.w.branch, None)
            body()
          }
      )
      try
        rnd.nextInt(5) match
          case 0 | 1 if m.model.latest.tables.nonEmpty =>
            val n = pick(m.model.latest.tables.keys)
            trace += s"rewrite ${n} of ${m.w.branch}"
            val o =
              if rnd.nextBoolean() then
                RewriteOptions()
              else
                RewriteOptions().withDeleteCoverage(0.1)
            try
              m.w.rewriteFiles(n, o)
            catch
              case e: WvletLangException
                  if inside.isDefined && RewriteRefusals.contains(e.statusCode) =>
                trace += s"  -> ${e.getMessage}"
          case 2 =>
            trace += s"compact ${m.w.branch}"
            m.w.compactNow()
          case _ =>
            val versions = pick(Seq(1, 1, 2, 5, 12))
            val dropped  = pick(Seq(0.0, 30.0))
            // Past the grace period too, so that the log is truncated and garbage collected: only
            // between commands, as no process may have read the log for days then
            val ahead =
              if inside.isEmpty && !running && rnd.nextInt(3) == 0 then
                4 * Day
              else
                60 * 1000L
            trace += s"expire: ${versions} versions, ${dropped} dropped days, ${ahead} ms ahead"
            expiredInside = true
            // From before the pass, so that what runs inside it knows
            def mark(): Unit = branches
              .values
              .foreach { b =>
                b.floor = b.floor.max(b.head - versions + 1)
                val latest = b.latest.drops.groupBy(_.name).map(_._2.last).toSet
                b.latest
                  .drops
                  .filter(d => dropped == 0 || !latest(d))
                  .foreach(d => lostDrops += d.table.uid -> d.last)
              }
            absorb(m.w.branch, None)
            mark()
            m.w
              .catalog
              .expire(
                Some(RetentionPolicy(0, versions, dropped)),
                System.currentTimeMillis() + ahead
              )
            absorb(m.w.branch, None)
            mark()
            if ahead > Day then
              truncated = true
              observer = LogCatalog.open(LogDatabases.storage(root))
              sessions.indices.foreach(i => sessions(i) = reopened(sessions(i)))
              maintenance = reopened(m)
        end match
      finally
        m.storage.disarm()
      end try
      absorb(m.w.branch, None)

    end maintain

    def run(steps: Int): Unit =
      (1 to steps).foreach { _ =>
        expiredInside = false
        val i = rnd.nextInt(2)
        if rnd.nextInt(12) == 0 then
          sessions(i) = reopened(sessions(i))
        val s     = sessions(i)
        val other = sessions(1 - i)
        rnd.nextInt(6) match
          case 0 =>
            maintain(None)
          case 1 =>
            maintain(Some(() => execute(s, None)))
          case 2 | 3 =>
            execute(s, None)
          case _ =>
            execute(
              s,
              Some(() =>
                (1 to 1 + rnd.nextInt(2)).foreach(_ =>
                  if rnd.nextInt(3) == 0 then
                    execute(other, None)
                  else
                    maintain(None)
                )
              )
            )
        // A session on a branch that another one dropped
        sessions
          .indices
          .filterNot(i => branches.contains(sessions(i).w.branch))
          .foreach(i => sessions(i) = Session())
        if rnd.nextInt(4) == 0 then
          check(open(LogDatabases.storage(root)))
      }
      check(open(LogDatabases.storage(root)))
      sessions.foreach(s => s.refresh())
      check(sessions(0).w)
      val issues = open(LogDatabases.storage(root)).checkNow().issues
      if issues.nonEmpty then
        throw AssertionError(s"check: ${issues}")
      externalFiles
        .find(p => externalStore.head(ObjectUri.parse(p)).isEmpty)
        .foreach(p => throw AssertionError(s"${p} was deleted"))

    end run

    // ---- Checking ----

    private def contentOf(t: TableSource): (Seq[String], Seq[String]) = (
      t.schema.names,
      t.scan(ScanSpec())
        .flatMap(b =>
          (0 until b.size).map(i =>
            b.columns
              .map(c =>
                c.get(i) match
                  case null =>
                    "null"
                  case x =>
                    x.toString
              )
              .mkString(",")
          )
        )
        .toSeq
        .sorted
    )

    // Every table of every version of every branch
    private def check(w: LogWarehouse): Unit =
      val was = w.branch
      branches
        .values
        .foreach { b =>
          w.useBranch(b.name)
          b.versions
            .foreach { (v, st) =>
              val mustRead = v >= b.floor || b.latest.snapshots.values.exists(_ == v)
              if mustRead then
                val names = w.catalog.at(v).tables.map(_._2.name).toSet
                if names != st.tables.keySet then
                  throw AssertionError(s"${b.name}@${v} has ${names}, not ${st.tables.keySet}")
              st.tables
                .foreach { (n, t) =>
                  val found =
                    try
                      Some(contentOf(w.tableAtVersion(n, v, "at")))
                    catch
                      // A process that opened from a root doesn't know the tables of older versions
                      case e: WvletLangException
                          if mayExpire(b, t.uid, v) &&
                            Seq(StatusCode.VERSION_EXPIRED, StatusCode.TABLE_NOT_FOUND).contains(
                              e.statusCode
                            ) =>
                        None
                      case e: Throwable =>
                        throw AssertionError(s"${n} of ${b.name}@${v}: ${e}", e)
                  found.foreach { c =>
                    stats.checked.incrementAndGet()
                    if c != t.content then
                      throw AssertionError(s"${n} of ${b.name}@${v} is ${c}, not ${t.content}")
                  }
                }
            }
          checkChanges(w, b)
        }
      w.useBranch(was)

    end check

    // The changes between two random versions of a table lead from the rows of one to the other's
    private def checkChanges(w: LogWarehouse, b: Branch): Unit =
      for
        _      <- 1 to 3
        (n, t) <- Option.when(b.latest.tables.nonEmpty)(pick(b.latest.tables))
      do
        val (from, st) = pick(b.versions)
        st.tables
          .values
          .find(_.uid == t.uid)
          .foreach { old =>
            val net = rnd.nextBoolean()
            try
              val counts = mutable.Map.empty[(Long, Long), Int] ++ old.pairs
              w.changesTable(n, from, b.head, net, Nil, "c")
                .scan(ScanSpec(columns = Some(Seq("k", "v", "_change"))))
                .foreach { x =>
                  (0 until x.size).foreach { i =>
                    val key =
                      (x.column(0).get(i).asInstanceOf[Long], x.column(1).get(i).asInstanceOf[Long])
                    val sign =
                      if Set("insert", "update_after").contains(x.column(2).get(i).toString) then
                        1
                      else
                        -1
                    counts(key) = counts.getOrElse(key, 0) + sign
                  }
                }
              val now = counts.filter(_._2 != 0).toMap
              if now != t.pairs then
                throw AssertionError(
                  s"changes of ${n} from ${b.name}@${from} (net: ${net}) give ${now}, not ${t
                      .pairs}"
                )
              stats.checked.incrementAndGet()
              if !net then
                stats.eachChange.incrementAndGet()
            catch
              case e: WvletLangException
                  if e.statusCode == StatusCode.VERSION_EXPIRED &&
                    (mayExpire(b, t.uid, from) || !net) =>
                ()
              // The changes of each transaction don't go past a drop
              case e: WvletLangException if e.statusCode == StatusCode.NOT_IMPLEMENTED && !net =>
                ()
            end try
          }

  end World

end LogCommandHistoryTest
