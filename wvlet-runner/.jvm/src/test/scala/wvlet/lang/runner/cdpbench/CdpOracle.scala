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
package wvlet.lang.runner.cdpbench

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.Connection
import java.sql.DriverManager
import java.time.ZoneOffset
import scala.collection.mutable.ListBuffer

/**
  * An independent oracle of a cdp-bench run: the README policies as hand-written DuckDB SQL
  * (`spec/cdp-bench/oracle/epoch.sql`) over the dataset's own files, in an in-memory DuckDB. It
  * shares nothing with the Flows but the files, so a policy bug that every strategy shares shows up
  * as a disagreement with the reference. Journeys keep their state in the oracle's own tables, so
  * epochs must run in order.
  */
class CdpOracle(val run: CdpRun) extends AutoCloseable:
  import CdpOracle.*

  private val conn: Connection = DriverManager.getConnection("jdbc:duckdb:")
  private var lastEpoch        = 0

  load()

  private def exec(sql: String): Unit =
    val st = conn.createStatement()
    try st.execute(sql)
    finally st.close()

  /** Rows of a query, each value as text (see [[text]]) */
  def rows(sql: String): Seq[Seq[String]] =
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

  // A dataset table as a DuckDB relation, with every column as text: a CSV file, a Parquet file,
  // or a folder of Parquet files, found the way the harness finds them
  private def source(name: String, dir: String = run.dataDir): String =
    val p = CdpBenchArm.dataFile(dir, name).toAbsolutePath
    if p.toString.endsWith(".csv") then
      s"read_csv('${p}', header = true, all_varchar = true)"
    else if Files.isDirectory(p) then
      s"read_parquet('${p}/*.parquet')"
    else
      s"read_parquet('${p}')"

  private def sec(col: String): String = s"epoch(${col}::VARCHAR::TIMESTAMP)::BIGINT"

  private def load(): Unit =
    def event(table: String) =
      s"""CREATE TABLE ${table}_events AS
         |SELECT event_id::VARCHAR AS event_id, anonymous_id::VARCHAR AS anonymous_id,
         |  customer_id::VARCHAR AS customer_id, source::VARCHAR AS source,
         |  event_type::VARCHAR AS event_type, ${sec("event_time")} AS event_sec,
         |  ${sec("received_at")} AS arrival_sec
         |FROM ${source(s"${table}_events")}""".stripMargin
    exec(s"""CREATE TABLE customers AS
         |SELECT customer_id::VARCHAR AS customer_id, email::VARCHAR AS email,
         |  phone::VARCHAR AS phone, country::VARCHAR AS country,
         |  lifecycle_stage::VARCHAR AS lifecycle_stage, email_opt_in::BOOLEAN AS email_opt_in,
         |  push_opt_in::BOOLEAN AS push_opt_in, ${sec("created_at")} AS created_sec
         |FROM ${source("customers")}""".stripMargin)
    exec(s"""CREATE TABLE attribute_updates AS
         |SELECT customer_id::VARCHAR AS customer_id, lifecycle_stage::VARCHAR AS lifecycle_stage,
         |  email_opt_in::BOOLEAN AS email_opt_in, push_opt_in::BOOLEAN AS push_opt_in,
         |  ${sec("updated_at")} AS attr_sec, ${sec("received_at")} AS arrival_sec
         |FROM ${source("attribute_updates")}""".stripMargin)
    exec(event("snapshot"))
    exec(event("stream"))
    exec("CREATE TABLE clock(epoch INTEGER, prev_cutoff_sec BIGINT, cutoff_sec BIGINT)")
    exec(
      run
        .clock
        .map(e => s"(${e.epoch}, ${e.prevCutoff}, ${e.cutoff})")
        .mkString("INSERT INTO clock VALUES ", ", ", "")
    )
    exec("""CREATE TABLE journey_state(customer_id VARCHAR, state VARCHAR, entered_sec BIGINT,
        |  wait_until_sec BIGINT, exited_sec BIGINT)""".stripMargin)
    exec("CREATE TABLE intents(epoch INTEGER, customer_id VARCHAR, action VARCHAR)")
    exec("CREATE TABLE audience_members(audience VARCHAR, profile_id VARCHAR)")
    exec(
      "CREATE TABLE audience_changes(epoch INTEGER, audience VARCHAR, profile_id VARCHAR, change VARCHAR)"
    )
    exec("""CREATE TABLE recovery_state(customer_id VARCHAR, state VARCHAR, entered_sec BIGINT,
        |  next_sec BIGINT, exited_sec BIGINT)""".stripMargin)
    exec(
      "CREATE TABLE recovery_intents(epoch INTEGER, customer_id VARCHAR, action VARCHAR, status VARCHAR)"
    )

  end load

  /** Compute the outputs after epoch `e`, which must be the next epoch of the clock */
  def epoch(e: CdpEpoch): Unit =
    if e.epoch != lastEpoch + 1 then
      throw IllegalStateException(s"oracle at epoch ${lastEpoch} can't run epoch ${e.epoch}")
    val values = run.values(e) + ("origin" -> run.origin.toEpochSecond(ZoneOffset.UTC))
    // A failed epoch may have advanced the journeys' state, so the oracle refuses to go on
    lastEpoch = -1
    values.foreach((k, v) => exec(s"SET VARIABLE ${k} = ${v}::BIGINT"))
    epochSql.foreach(exec)
    lastEpoch = e.epoch

  /** The rows of an output table, `columns` in order, sorted as text */
  def table(name: String, columns: Seq[String]): Seq[Seq[String]] = rows(
    s"SELECT ${columns.mkString(", ")} FROM ${name}"
  ).sortBy(_.mkString("\u0000"))

  /** The statistics of the last epoch, sorted by metric */
  def stats: Seq[(String, Long)] = rows("SELECT metric, value FROM stats")
    .map(r => r(0) -> r(1).toLong)
    .sortBy(_._1)

  override def close(): Unit = conn.close()

end CdpOracle

object CdpOracle:
  /** The oracle's statements, run in order every epoch */
  lazy val epochSql: Seq[String] =
    val text = Files.readString(Paths.get(CdpBenchArm.specDir, "oracle", "epoch.sql"))
    text
      .split("\n")
      .filterNot(_.trim.startsWith("--"))
      .mkString("\n")
      .split(";")
      .map(_.trim)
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

  /** The output tables compared with the oracle, and their columns */
  val tables: Seq[(String, Seq[String])] =
    CdpBenchTest.outputColumns :+ ("profile_activity" -> Seq("profile_id", "recency", "event_id"))

  /**
    * Fail unless the arm's outputs after epoch `e` equal the oracle's: every table of [[tables]] as
    * sorted rows, and the statistics. Names the first table and row that differ
    */
  def assertAgree(a: CdpBenchArm, oracle: CdpOracle, e: CdpEpoch): Unit =
    def fail(name: String, got: Seq[Any], want: Seq[Any]): Nothing =
      val row = got.diff(want).headOption.map(r => s"${a.arm} has ${r}")
      throw AssertionError(
        s"${a.arm} differs from the oracle at epoch ${e.epoch} in ${name}: ${got.size} vs ${want
            .size} rows, first difference ${row
            .orElse(want.diff(got).headOption.map(r => s"the oracle has ${r}"))
            .getOrElse("in order")}"
      )
    tables.foreach { (name, cols) =>
      val got = a
        .rows(s"from cdp.main.${name}\nselect ${cols.mkString(", ")}")
        .map(_.map(text))
        .sortBy(_.mkString("\u0000"))
      val want = oracle.table(name, cols)
      if got != want then
        fail(name, got, want)
    }
    val (got, want) = (a.stats(e), oracle.stats)
    if got != want then
      fail("stats", got, want)

end CdpOracle
