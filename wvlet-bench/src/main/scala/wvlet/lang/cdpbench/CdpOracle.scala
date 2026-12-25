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
package wvlet.lang.cdpbench

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.Connection
import java.sql.DriverManager
import java.time.ZoneOffset
import scala.collection.mutable.ListBuffer

/**
  * An independent oracle of a cdp-bench run: the README policies as Wvlet queries (one `.wv` file
  * per step under `spec/cdp-bench/oracle/`), compiled to DuckDB SQL by Wvlet's SQL generator and
  * run in an in-memory DuckDB through JDBC, over the dataset's own files. It shares nothing with
  * the Flows but the files and the language: not the Flow executor, the engine, or L-Store, so a
  * policy bug that every strategy shares shows up as a disagreement with the reference. Journeys
  * keep their state in the oracle's own tables, so epochs must run in order.
  */
class CdpOracle(val run: CdpRun) extends AutoCloseable:
  import CdpOracle.*

  private val conn: Connection = DriverManager.getConnection("jdbc:duckdb:")
  private var lastEpoch        = 0
  // The identity rounds are the same SQL every epoch
  private lazy val (labelStep, labelsChanged, labelsAdvance) = (
    compile(read("unify/id_labels_step.wv")),
    compile(read("unify/id_labels_changed.wv")),
    compile(read("unify/id_labels_advance.wv"))
  )

  load()

  private def exec(sql: String): Unit =
    val st = conn.createStatement()
    try st.execute(sql)
    finally st.close()

  // Rows of a query, each value as text (see [[text]])
  private def rows(sql: String): Seq[Seq[String]] =
    val st = conn.createStatement()
    try
      val rs  = st.executeQuery(sql)
      val n   = rs.getMetaData.getColumnCount
      val buf = ListBuffer.empty[Seq[String]]
      while rs.next() do
        buf += (1 to n).map(i => text(rs.getObject(i)))
      buf.toSeq
    finally
      st.close()

  // A dataset table as a Wvlet relation: a CSV file read as text, a Parquet file, or a folder of
  // Parquet files, found the way the harness finds them
  private def source(name: String): String =
    val p = CdpBenchArm.dataFile(run.dataDir, name).toAbsolutePath
    if p.toString.endsWith(".csv") then
      s"read_csv('${p}', header = true, all_varchar = true)"
    else if Files.isDirectory(p) then
      s"'${p}/*.parquet'"
    else
      s"'${p}'"

  private def load(): Unit =
    val raw   = sources.map(t => s"from ${source(t)}\nsave to raw_${t}")
    val clock = run
      .clock
      .map(e => s"[${e.epoch}, ${e.prevCutoff}, ${e.cutoff}]")
      .mkString("val clock_rows(epoch, prev_cutoff_sec, cutoff_sec) = [", ", ", "]")
    compile(
      (
        raw ++
          (sources.map(t => read(s"load/${t}.wv")) :+ s"${clock}\n${read("load/clock.wv")}") :+
          read("load/state.wv")
      ).mkString("\n;\n"),
      withTables = true
    ).foreach(exec)

  /** Compute the outputs after epoch `e`, which must be the next epoch of the clock */
  def epoch(e: CdpEpoch): Unit =
    if e.epoch != lastEpoch + 1 then
      throw IllegalStateException(s"oracle at epoch ${lastEpoch} can't run epoch ${e.epoch}")
    val values  = run.values(e) + ("origin" -> run.origin.toEpochSecond(ZoneOffset.UTC))
    val prelude = values.map((k, v) => s"val run_${k} = ${v}").mkString("\n")
    def unit(files: Seq[String]) = compile(
      s"${prelude}\n${files.map(read).mkString("\n;\n")}",
      withTables = true
    )
    val (beforeIdentity, afterIdentity) = (unit(identitySteps), unit(epochSteps))
    // A failed epoch may have advanced the journeys' state, so the oracle refuses to go on
    lastEpoch = -1
    beforeIdentity.foreach(exec)
    // Identity components to a fixpoint: Wvlet has no recursive query, so the rounds run here
    labelStep.foreach(exec)
    while rows(labelsChanged.last).head.head.toLong > 0 do
      labelsAdvance.foreach(exec)
      labelStep.foreach(exec)
    afterIdentity.foreach(exec)
    lastEpoch = e.epoch

  /** The rows of output tables, `columns` in order, each table's rows sorted as text */
  def tables(columns: Seq[(String, Seq[String])]): Seq[Seq[Seq[String]]] = compile(
    columns.map((name, cols) => s"from ${name}\nselect ${cols.mkString(", ")}").mkString("\n;\n")
  ).map(sql => rows(sql).sortBy(_.mkString("\u0000")))

  /** The rows of a Wvlet query over the oracle's tables, each value as text */
  def query(wv: String): Seq[Seq[String]] = rows(compile(wv).last)

  override def close(): Unit = conn.close()

end CdpOracle

object CdpOracle:
  /** The dataset tables the oracle reads, each normalized by `load/<table>.wv` */
  val sources: Seq[String] = Seq(
    "customers",
    "attribute_updates",
    "deletion_requests",
    "snapshot_events",
    "stream_events",
    "order_lines",
    "order_updates",
    "products",
    "campaigns"
  )

  /** The steps of an epoch up to the identity rounds, in order */
  val identitySteps: Seq[String] = Seq(
    "pipeline/erasures.wv",
    "pipeline/deliveries.wv",
    "pipeline/erased_devices.wv",
    "pipeline/kept_deliveries.wv",
    "pipeline/events.wv",
    "pipeline/customers_live.wv",
    "pipeline/sealed_updates.wv",
    "unify/id_nodes.wv",
    "unify/id_edges.wv",
    "unify/id_labels.wv"
  )

  /** The steps of an epoch after the identity rounds, in order */
  val epochSteps: Seq[String] = Seq(
    "unify/identity_map.wv",
    "unify/id_lookup.wv",
    "unify/unify_result_key_stats.wv",
    "unify/unify_source_key_stats.wv",
    "unify/first_seen.wv",
    "unify/persistent_id_lookup.wv",
    "unify/events_enriched.wv",
    "unify/unify_master.wv",
    "audience/profiles.wv",
    "audience/profile_events.wv",
    "audience/behavior_web.wv",
    "audience/behavior_app.wv",
    "audience/behavior_email.wv",
    "audience/behavior_orders.wv",
    "pipeline/product_catalog.wv",
    "pipeline/campaign_catalog.wv",
    "pipeline/order_line_state.wv",
    "audience/activities.wv",
    "audience/profile_attributes_computed.wv",
    "segment/cart_window.wv",
    "segment/cart_customers.wv",
    "segment/audience_prior.wv",
    "segment/audience_members.wv",
    "segment/audience_changes.wv",
    "journey/journey_audiences.wv",
    "journey/epoch_erasures.wv",
    "journey/erase_journeys.wv",
    "journey/journey_checked.wv",
    "journey/journey_advanced.wv",
    "journey/journey_intents.wv",
    "journey/journey_next.wv",
    "journey/journey_state.wv",
    "journey/recovery_active.wv",
    "journey/recovery_exits.wv",
    "journey/recovery_due.wv",
    "journey/recovery_new_intents.wv",
    "journey/recovery_next.wv",
    "journey/recovery_state.wv",
    "stats/stats.wv"
  )

  private val oracleDir = Paths.get(CdpBenchArm.specDir, "oracle")

  private def read(file: String): String = Files.readString(oracleDir.resolve(file))

  private lazy val stateTables: String = read("tables.wv")

  /**
    * The DuckDB statements of a Wvlet unit, in order. `withTables` declares the state tables first,
    * so `append to` inserts into them. A fresh compiler per unit: a compiler keeps every unit it
    * compiled, and the run values are top-level vals that differ by epoch
    */
  def compile(wv: String, withTables: Boolean = false): Seq[String] =
    val unit = CompilationUnit.fromWvletString(
      if withTables then
        s"${stateTables}\n${wv}"
      else
        wv
    )
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(), dbType = DBType.DuckDB)
    )
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    val ctx = result
      .context
      .withCompilationUnit(unit)
      .withDebugRun(false)
      .newContext(Symbol.NoSymbol)
    GenSQL
      .generateSQL(unit)(using ctx)
      .split("\n;\n")
      .map(_.stripSuffix("\n;").trim)
      .filter(_.nonEmpty)
      .toSeq

  /**
    * A value as text, the same for both engines: null as `null`, a whole number without a fraction
    * whatever its type, other values by `String.valueOf`
    */
  def text(v: Any): String =
    v match
      case null =>
        "null"
      case n: java.lang.Number =>
        val d = BigDecimal(n.toString)
        if d.isWhole then
          d.toBigInt.toString
        else
          d.bigDecimal.stripTrailingZeros.toPlainString
      case other =>
        String.valueOf(other)

  /** A value the reference printed with `String.valueOf`, as [[text]] prints it */
  private def normalize(v: String): String =
    if v.nonEmpty && (v.head.isDigit || v.head == '-') then
      try
        text(java.math.BigDecimal(v))
      catch
        case _: NumberFormatException =>
          v
    else
      v

  /**
    * The oracle's outputs after the last epoch, by the names of [[CdpChecks.outputs]], each table's
    * rows sorted
    */
  def outputs(oracle: CdpOracle): Map[String, Any] =
    val names =
      CdpChecks.outputColumns ++
        Seq(
          "unify_source_key_stats" -> Seq("source", "key_type", "key_rows", "distinct_ids"),
          "unify_result_key_stats" ->
            Seq("id_type", "ids", "canonical_ids", "max_ids_per_canonical")
        )
    val (tableRows, statRows) = oracle
      .tables(names :+ ("stats" -> Seq("metric", "value")))
      .splitAt(names.size)
    val tables = names.map(_._1).zip(tableRows)
    // The statistics of the last epoch, sorted by metric
    val stats = statRows.head.map(r => r(0) -> r(1).toLong).sortBy(_._1)
    (tables :+ ("stats" -> stats)).toMap

  private def sortedRows(v: Any): Any =
    v match
      case rows: Seq[?] if rows.forall(_.isInstanceOf[Seq[?]]) =>
        rows
          .map(_.asInstanceOf[Seq[Any]].map(c => normalize(String.valueOf(c))))
          .sortBy(_.mkString("\u0000"))
      case other =>
        other

  /** The audiences the oracle's SQL implements: the base audiences of every run */
  val audiences: Set[String] = CdpAudienceRules.names(CdpAudienceRules.base(0)).toSet

  /** The computed attributes the oracle's SQL implements: the base ones of every run */
  val attributes: Set[String] = CdpComputedAttributes.names(CdpComputedAttributes.base(0)).toSet

  // The rows and statistics of the oracle's audiences and computed attributes only; others are
  // checked by the strategies agreeing with the reference
  private def onlyOracleAudiences(name: String, v: Any): Any =
    (name, v) match
      case ("profile_attributes_computed", rows: Seq[?]) =>
        rows.filter(r => attributes.contains(String.valueOf(r.asInstanceOf[Seq[Any]](1))))
      case ("audience_members", rows: Seq[?]) =>
        rows.filter(r => audiences.contains(String.valueOf(r.asInstanceOf[Seq[Any]](0))))
      case ("audience_changes", rows: Seq[?]) =>
        rows.filter(r => audiences.contains(String.valueOf(r.asInstanceOf[Seq[Any]](1))))
      case ("stats", rows: Seq[?]) =>
        rows.filter {
          case (m: String, _) if m.startsWith("audience_") =>
            audiences.exists(a =>
              m == s"audience_${a}" || m == s"audience_entered_${a}" || m == s"audience_exited_${a}"
            )
          case _ =>
            true
        }
      case _ =>
        v

  /**
    * Fail unless the reference's outputs after epoch `e` (`want`, from [[CdpChecks.outputs]]) equal
    * the oracle's: every table as sorted rows, and the statistics, over the oracle's audiences.
    * Names the first table and row that differ
    */
  def assertAgree(arm: String, want: Seq[(String, Any)], oracle: CdpOracle, e: CdpEpoch): Unit =
    val have = outputs(oracle)
    want
      .map((name, w) => name -> onlyOracleAudiences(name, w))
      .foreach { (name, w) =>
        val got    = sortedRows(w)
        val expect = sortedRows(
          have.getOrElse(name, throw AssertionError(s"the oracle has no output ${name}"))
        )
        if got != expect then
          val (g, x) = (asSeq(got), asSeq(expect))
          val row    = g
            .diff(x)
            .headOption
            .map(r => s"${arm} has ${r}")
            .orElse(x.diff(g).headOption.map(r => s"the oracle has ${r}"))
            .getOrElse("in order")
          throw AssertionError(
            s"${arm} differs from the oracle at epoch ${e.epoch} in ${name}: ${g.size} vs ${x
                .size} rows, first difference ${row}"
          )
      }

  private def asSeq(v: Any): Seq[Any] =
    v match
      case s: Seq[?] =>
        s
      case other =>
        Seq(other)

end CdpOracle
