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

import wvlet.lang.engine.catalog.lstore.CatalogCondition.*
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitBackoff
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogTransaction
import wvlet.lang.lstore.LogValue.*
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import scala.util.Random

/**
  * Random catalog operations from two processes sharing one log, against a naive model that keeps
  * the whole state after every seq. Each process builds its transactions from its own, possibly
  * stale, view, as concurrent writers do. Every commit decision must match the model's, and both
  * processes must read every seq as the model does.
  */
class LogCatalogModelTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  import LogCatalogModelTest.*

  test("should decide and read every seq as a naive model does") {
    run(1 to 25, compacting = false)
  }

  test("should decide and read as the model does with roots, reopened processes, and small sets") {
    run(101 to 112, compacting = true)
  }

  private def run(seeds: Seq[Int], compacting: Boolean): Unit =
    // The processes take turns in one thread, so the wait of contended committers has no use
    def process(storage: LogStorage): LogCatalog =
      val c = LogCatalog.open(storage, backoff = CommitBackoff.none)
      c.rootSetFiles = 3
      c
    for seed <- seeds do
      val rnd     = Random(seed)
      val storage = newStorage()
      LogCatalog.create(storage)
      val procs = scala.collection.mutable.ArrayBuffer(process(storage), process(storage))
      var model = Vector(NState.empty)
      for step <- 1 to 50 do
        val proc = procs(rnd.nextInt(procs.size))
        if rnd.nextInt(4) == 0 then
          proc.head
        if compacting && rnd.nextInt(6) == 0 then
          proc.compact()
        if compacting && rnd.nextInt(8) == 0 then
          procs(rnd.nextInt(procs.size)) = process(storage)
        val view = proc.at(proc.appliedSeq)
        val txs  = (1 to (1 + rnd.nextInt(3))).map { _ =>
          val (ops, conditions) = randomTx(rnd, view)
          proc.transaction(ops, conditions)
        }
        // The committer catches up before validating, so the batch lands on the latest state
        val (accepted, next) = NState.commit(model, txs)
        val results          = proc.commitAll(txs)
        val label            = s"seed ${seed}, step ${step}"
        results
          .zip(accepted)
          .foreach {
            case (CommitResult.Committed(seq), Some(_)) =>
              seq shouldBe model.size.toLong
            case (CommitResult.Conflict(_), None) =>
              ()
            case (got, want) =>
              fail(
                s"${label}: the catalog gives ${got}, but the model ${want.getOrElse("rejects")}"
              )
          }
        model = next
      end for
      procs.foreach { p =>
        p.head shouldBe model.size - 1L
        (0 until model.size).foreach(seq => observe(p.at(seq)) shouldBe model(seq).observed(model))
      }
    end for

  end run

end LogCatalogModelTest

object LogCatalogModelTest:
  private val names = Seq("a", "b", "c", "d")

  /** What a read sees, in a form both the catalog and the model produce */
  case class Observed(
      tables: Map[LogId, (String, Int, Map[String, String])],
      schemas: Map[LogId, Seq[(Int, ColumnRow)]],
      files: Map[LogId, Set[(FileId, String)]],
      snapshots: Map[String, SnapshotRow],
      commits: Set[String]
  )

  def observe(v: CatalogView): Observed =
    val tables = v.tables.toMap
    Observed(
      tables.map((id, t) => id -> (t.name, t.schemaVersion, t.properties)),
      tables.map((id, _) => id -> v.schema(id)),
      tables.map((id, _) => id -> v.files(id).map((f, p) => f -> p.file.path).toSet),
      v.snapshots.toMap,
      v.commits.map(_._1).toSet
    )

  private def stats(rnd: Random): DataFile =
    val lo = rnd.nextInt(100).toLong
    DataFile(
      s"data/${rnd.nextInt(1000)}.parquet",
      10,
      100,
      Seq(ColumnStats(0, LongValue(lo), LongValue(lo + rnd.nextInt(20)), 0))
    )

  /** A transaction built from `view`, valid or not there, with the conditions it stages */
  def randomTx(rnd: Random, view: CatalogView): (Seq[CatalogOp], Seq[CatalogCondition]) =
    val tables                          = view.tables.toIndexedSeq
    def pick: Option[(LogId, TableRow)] =
      if tables.isEmpty then
        None
      else
        Some(tables(rnd.nextInt(tables.size)))
    def name = names(rnd.nextInt(names.size))
    rnd.nextInt(15) match
      case 11 =>
        // save to: replace every file, unless the files changed since the base
        pick match
          case Some((id, t)) =>
            (
              Seq(RetireAll(id), AddFiles(id, t.schemaVersion, Seq(stats(rnd)))),
              Seq(NoFileChangeSince(id, view.seq))
            )
          case None =>
            (Seq.empty, Seq.empty)
      case 12 =>
        // A copy-on-write delete of rows with x in [lo, lo + 10]
        pick match
          case Some((id, t)) =>
            val lo    = rnd.nextInt(100).toLong
            val files = view.files(id).filter(_ => rnd.nextBoolean()).map(_._1)
            (
              Seq(RetireFiles(id, files), AddFiles(id, t.schemaVersion, Seq(stats(rnd)))),
              Seq(
                NoMatchingFileSince(
                  id,
                  view.seq,
                  Seq(ColumnRange(0, LongValue(lo), LongValue(lo + 10)))
                )
              )
            )
          case None =>
            (Seq.empty, Seq.empty)
      case other =>
        (randomOps(rnd, view, other, pick, name), Seq.empty)
    end match

  end randomTx

  private def randomOps(
      rnd: Random,
      view: CatalogView,
      kind: Int,
      pick: => Option[(LogId, TableRow)],
      name: => String
  ): Seq[CatalogOp] =
    kind match
      case 0 | 1 =>
        Seq(
          CreateTable(name, Seq(ColumnDef("x", "int"))),
          AddFiles(LogId.created(0), 1, Seq(stats(rnd)))
        )
      case 2 =>
        pick.map((id, _) => DropTable(id)).toSeq
      case 3 =>
        pick.map((id, _) => RenameTable(id, name)).toSeq
      case 4 =>
        pick
          .map { (id, t) =>
            val cols = view.schema(id).map((c, r) => SchemaColumn(Some(c), r.name, "long"))
            SetSchema(id, t.schemaVersion, cols :+ SchemaColumn(None, s"y${t.nextColumnId}", "int"))
          }
          .toSeq
      case 5 | 6 =>
        pick.map((id, t) => AddFiles(id, 1 + rnd.nextInt(t.schemaVersion), Seq(stats(rnd)))).toSeq
      case 7 =>
        pick
          .map { (id, t) =>
            val files = view.files(id).filter(_ => rnd.nextBoolean()).map(_._1)
            RetireFiles(id, files)
          }
          .toSeq
      case 8 =>
        Seq(CreateSnapshot(s"s${rnd.nextInt(6)}", pick.map(_._1), view.seq))
      case 13 =>
        pick
          .map((id, _) => SetProperties(id, Map(s"k${rnd.nextInt(3)}" -> s"v${rnd.nextInt(3)}")))
          .toSeq
      case 9 =>
        if view.seq == 0 then
          Seq.empty
        else
          pick.map((id, _) => CloneTable(s"k${rnd.nextInt(12)}", id, view.seq)).toSeq
      case 14 =>
        // A table of an earlier version, dropped or live, under its name then or another one
        if view.seq <= 1 then
          Seq.empty
        else
          val at     = 1 + rnd.nextInt(view.seq.toInt - 1)
          val tables = view.past(at).tables.toIndexedSeq
          if tables.isEmpty then
            Seq.empty
          else
            val (id, t) = tables(rnd.nextInt(tables.size))
            val n       =
              if rnd.nextBoolean() then
                t.name
              else
                name
            Seq(RestoreTable(id, n, at))
      case _ =>
        pick.map((id, _) => RetireAll(id)).toSeq

  /** The naive model: the whole state, one copy per seq */
  case class NState(
      tables: Map[LogId, TableRow],
      columns: Map[(LogId, Int), Seq[(Int, ColumnRow)]],
      files: Map[LogId, Map[FileId, PartitionRow]],
      tombs: Set[(LogId, FileId)],
      fileChange: Map[LogId, Long],
      snapshots: Map[String, SnapshotRow],
      txIds: Set[String]
  ):
    def inherited(id: LogId, history: Vector[NState]): Map[FileId, PartitionRow] =
      tables(id) match
        case TableRow(_, _, _, Some(p), Some(fork), _, _, _) =>
          history(fork.toInt).liveFiles(p, history).filterNot((f, _) => tombs((id, f)))
        case _ =>
          Map.empty

    def liveFiles(id: LogId, history: Vector[NState]): Map[FileId, PartitionRow] =
      inherited(id, history) ++ files.getOrElse(id, Map.empty)

    def schemaOf(id: LogId, version: Int, history: Vector[NState]): Seq[(Int, ColumnRow)] =
      columns.get((id, version)) match
        case Some(cs) =>
          cs
        case None =>
          tables(id) match
            case TableRow(_, _, _, Some(p), Some(fork), _, _, _) =>
              history(fork.toInt).schemaOf(p, version, history)
            case _ =>
              Seq.empty

    def observed(history: Vector[NState]): Observed = Observed(
      tables.map((id, t) => id -> (t.name, t.schemaVersion, t.properties)),
      tables.map((id, t) => id -> schemaOf(id, t.schemaVersion, history).sortBy(_._1)),
      tables.map((id, _) => id -> liveFiles(id, history).map((f, p) => f -> p.file.path).toSet),
      snapshots,
      txIds
    )

    def touched(id: LogId, seq: Long): NState = copy(fileChange = fileChange + (id -> seq))

    private def nameFree(name: String): Boolean =
      name.nonEmpty && !tables.values.exists(_.name == name)

    /** The state after `op`, or None when it is invalid here */
    def applyOp(
        op: CatalogOp,
        seq: Long,
        tx: Int,
        ord: Int,
        history: Vector[NState]
    ): Option[NState] =
      def res(t: LogId): Option[LogId] =
        if !t.isRelative then
          Some(t)
        else
          Option.when(t.ord < ord)(LogId(seq, tx, t.ord))
      def live(t: LogId): Option[(LogId, TableRow)] = res(t).flatMap(i => tables.get(i).map(i -> _))
      op match
        case _: AttachPartitionSet =>
          // Partition sets are checked by LogCatalogConformanceTest against the Lean model
          throw IllegalStateException("This model doesn't generate AttachPartitionSet")
        case _: RewriteFiles =>
          // Rewrites are checked by LogCatalogConformanceTest against the Lean model
          throw IllegalStateException("This model doesn't generate RewriteFiles")
        case _: AddDeletes =>
          // Delete files are checked by LogCatalogConformanceTest against the Lean model
          throw IllegalStateException("This model doesn't generate AddDeletes")
        case _: SetHorizon =>
          // Horizons are checked by CatalogTruncationTest and LogCatalogConformanceTest
          throw IllegalStateException("This model doesn't generate SetHorizon")
        case _: CreateSchema | _: DropSchema | _: RenameSchema =>
          // Schemas are checked by LogCatalogConformanceTest against the Lean model
          throw IllegalStateException("This model doesn't generate schema operations")
        case _: CreateWorkspace | _: PutFiles | _: DeleteFiles | _: CommitMessage | _: MergeFrom |
            _: TransactionMetadata =>
          // Workspaces are checked by LogCatalogWorkspacesTest and LogCatalogConformanceTest
          throw IllegalStateException("This model doesn't generate workspace operations")
        case CreateTable(name, cols, _) =>
          Option.when(nameFree(name) && cols.map(_.name).distinct.size == cols.size) {
            val id = LogId(seq, tx, ord)
            copy(
              tables = tables + (id -> TableRow(name, 1, cols.size)),
              columns =
                columns +
                  ((id, 1) -> cols.zipWithIndex.map((c, i) => i -> ColumnRow(c.name, c.dataType)))
            ).touched(id, seq)
          }
        case DropTable(t) =>
          live(t).map((id, _) => copy(tables = tables - id))
        case RenameTable(t, name, _) =>
          live(t)
            .filter(_ => nameFree(name))
            .map((id, row) => copy(tables = tables + (id -> row.copy(name = name))))
        case SetSchema(t, base, cols) =>
          live(t).flatMap { (id, row) =>
            val current = schemaOf(id, row.schemaVersion, history).toMap
            val ok      =
              row.schemaVersion == base && cols.map(_.name).distinct.size == cols.size &&
                cols.forall(c =>
                  c.id
                    .forall(i =>
                      current.get(i).exists(o => CatalogSemantics.widens(o.dataType, c.dataType))
                    )
                )
            Option.when(ok) {
              var next = row.nextColumnId
              val cs   = cols.map { c =>
                val i = c
                  .id
                  .getOrElse {
                    next += 1;
                    next - 1
                  }
                i -> ColumnRow(c.name, c.dataType)
              }
              val v = row.schemaVersion + 1
              copy(
                tables = tables + (id        -> row.copy(schemaVersion = v, nextColumnId = next)),
                columns = columns + ((id, v) -> cs)
              )
            }
          }
        case AddFiles(t, v, fs) =>
          live(t)
            .filter((_, row) => v >= 1 && v <= row.schemaVersion)
            .map { (id, _) =>
              val added = fs
                .zipWithIndex
                .map((f, n) => FileId(seq, tx, ord, n) -> PartitionRow(f, v))
              copy(files = files + (id -> (files.getOrElse(id, Map.empty) ++ added))).touched(
                id,
                seq
              )
            }
        case RetireFiles(t, fids) =>
          live(t).flatMap { (id, _) =>
            val own = files.getOrElse(id, Map.empty)
            val inh = inherited(id, history)
            Option.when(
              fids.distinct.size == fids.size &&
                fids.forall(f => own.contains(f) || inh.contains(f))
            ) {
              copy(
                files = files + (id -> (own -- fids)),
                tombs = tombs ++ fids.filterNot(own.contains).map(id -> _)
              ).touched(id, seq)
            }
          }
        case RetireAll(t) =>
          live(t).map { (id, _) =>
            copy(
              files = files + (id -> Map.empty),
              tombs = tombs ++ inherited(id, history).keys.map(id -> _)
            ).touched(id, seq)
          }
        case CreateSnapshot(name, t, at) =>
          val ok =
            name.nonEmpty && !snapshots.contains(name) && at >= 0 && at < seq &&
              t.forall(i => !i.isRelative && history(at.toInt).tables.contains(i))
          Option.when(ok)(copy(snapshots = snapshots + (name -> SnapshotRow(t, at))))
        case CloneTable(name, parent, fork, _) =>
          val p =
            Option
              .when(!parent.isRelative && fork >= 1 && fork < seq)(
                history(fork.toInt).tables.get(parent)
              )
              .flatten
          p.filter(r => nameFree(name) && r.depth < CatalogSemantics.maxCloneDepth)
            .map { r =>
              val id = LogId(seq, tx, ord)
              copy(
                tables =
                  tables + (
                    id ->
                      TableRow(
                        name,
                        r.schemaVersion,
                        r.nextColumnId,
                        Some(parent),
                        Some(fork),
                        r.depth + 1,
                        r.properties
                      )
                  ),
                columns =
                  columns + (
                    (id, r.schemaVersion) ->
                      history(fork.toInt).schemaOf(parent, r.schemaVersion, history)
                  )
              ).touched(id, seq)
            }
        case SetProperties(t, props) =>
          live(t).map((id, row) =>
            copy(tables = tables + (id -> row.copy(properties = row.properties ++ props)))
          )
        case RestoreTable(t, name, at, _) =>
          for
            id <- res(t)
            p  <- Option.when(at >= 1 && at < seq)(history(at.toInt).tables.get(id)).flatten
            cur = tables.get(id)
            if cur.exists(_.name == name) || nameFree(name)
            last <- cur.orElse(history.reverseIterator.flatMap(_.tables.get(id)).nextOption())
          yield
            val changed = p.schemaVersion != last.schemaVersion
            val v       =
              if changed then
                last.schemaVersion + 1
              else
                last.schemaVersion
            val cols =
              if changed then
                columns + ((id, v) -> history(at.toInt).schemaOf(id, p.schemaVersion, history))
              else
                columns
            copy(
              tables =
                tables + (
                  id ->
                    p.copy(
                      name = name,
                      schemaVersion = v,
                      nextColumnId = p.nextColumnId.max(last.nextColumnId)
                    )
                ),
              columns = cols
            )
      end match

    end applyOp

    def conditionsHold(tx: LogTransaction): Boolean =
      !txIds.contains(tx.txId) &&
        tx.conditions
          .map(CatalogCodec.decode)
          .forall {
            case NoFileChangeSince(t, base) =>
              tables.contains(t) && fileChange.getOrElse(t, 0L) <= base
            case NoMatchingFileSince(t, base, pred) =>
              tables.contains(t) &&
              files
                .getOrElse(t, Map.empty)
                .forall((f, p) => f.seq <= base || !CatalogSemantics.mayMatch(p.file, pred))
            case _: NoPathChangeSince | _: ReusesObjects =>
              throw IllegalStateException("This model doesn't generate workspace conditions")
          }

  end NState

  object NState:
    val empty = NState(Map.empty, Map.empty, Map.empty, Set.empty, Map.empty, Map.empty, Set.empty)

    /** Commits a batch at the next seq; returns each transaction's state if accepted */
    def commit(
        history: Vector[NState],
        txs: Seq[LogTransaction]
    ): (Seq[Option[NState]], Vector[NState]) =
      val seq      = history.size.toLong
      var state    = history.last
      var accepted = 0
      val results  = txs.map { tx =>
        val after =
          if !state.conditionsHold(tx) then
            None
          else
            tx.operations
              .map(CatalogCodec.decode)
              .zipWithIndex
              .foldLeft(Option(state)) { case (s, (op, ord)) =>
                s.flatMap(_.applyOp(op, seq, accepted, ord, history))
              }
              .map(s => s.copy(txIds = s.txIds + tx.txId))
        after.foreach { s =>
          state = s
          accepted += 1
        }
        after
      }
      if accepted == 0 then
        (results, history)
      else
        (results, history :+ state)

  end NState

end LogCatalogModelTest
