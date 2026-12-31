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
package wvlet.lang.oltp.connector

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.KeyedTableStore

import java.io.PrintWriter
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.Random
import scala.util.control.NonFatal

/**
  * One server of a replicated store with clients, for `scripts/failover-test.sh`, and the check of
  * what the clients of all servers saw.
  *
  *   - `run <dir> <name> <clients> <key=value>...` opens the connector with these properties, and
  *     runs transactions while this server is the writer. `<dir>/control` holds `run`, `pause`, or
  *     `dump`, which writes the rows into `<dir>/dump`.
  *   - `check <clock-millis> <dump> <history>...` checks the histories.
  */
object FailoverNode:
  import FailoverHistory.*

  private val keys = 200

  def main(args: Array[String]): Unit =
    args.toList match
      case "run" :: dir :: name :: clients :: props =>
        run(
          Path.of(dir),
          name,
          clients.toInt,
          props.map(_.split("=", 2)).map(p => p(0) -> p(1)).toMap
        )
      case "check" :: clock :: dump :: histories =>
        check(clock.toLong, Path.of(dump), histories.map(Path.of(_)))
      case _ =>
        sys.error(
          "Use: run <dir> <name> <clients> <key=value>..., or check <millis> <dump> <file>..."
        )

  private def run(dir: Path, name: String, clients: Int, props: Map[String, String]): Unit =
    val connector = OltpConnectorFactory.create(
      ConnectorConfig(
        name = "app",
        `type` = "oltp",
        properties =
          props ++
            Map(
              "ddl" ->
                "create table kv (k bigint primary key, v text); create table done (id text primary key);",
              "path" -> dir.resolve("store").toString
            )
      ),
      WorkEnv(dir.toString)
    )
    val tables  = connector.keyedTables.get
    val start   = System.currentTimeMillis()
    val history = PrintWriter(
      Files.newBufferedWriter(
        dir.resolve(s"history-${name}-${start}"),
        StandardOpenOption.CREATE_NEW
      )
    )
    def log(fields: Seq[Any]): Unit = history.synchronized {
      history.println(fields.mkString("\t"))
      history.flush()
    }
    val control = dir.resolve("control")
    def command = scala.util.Try(Files.readString(control).trim).getOrElse("pause")
    @volatile
    var running = false
    val number  = AtomicLong()
    (0 until clients).foreach { c =>
      val rnd = Random(start + c)
      val t   = Thread(() =>
        while true do
          val worked =
            running && runOne(tables, s"${name}-${start}-${number.incrementAndGet()}", rnd, log)
          if !worked then
            Thread.sleep(20)
      )
      t.setDaemon(true)
      t.start()
    }
    var dumped = false
    while true do
      val c = command
      running = c == "run"
      if c == "dump" && !dumped then
        dumped = dump(tables, dir.resolve("dump"))
      Thread.sleep(50)

  end run

  /** Runs a transaction, unless this server isn't the writer */
  private def runOne(
      tables: KeyedTableStore,
      id: String,
      rnd: Random,
      log: Seq[Any] => Unit
  ): Boolean =
    val from = System.currentTimeMillis()
    try
      val tx     = tables.begin()
      val chosen = Seq.fill(1 + rnd.nextInt(4))(rnd.nextInt(keys).toLong).distinct
      val writes =
        if rnd.nextInt(4) == 0 then
          Nil
        else
          chosen.take(1 + rnd.nextInt(2))
      val reads = chosen.map(k => s"${k}=${tx.get("kv", Seq(k)).fold("")(_(1).toString)}")
      writes.foreach(k => tx.put("kv", Array(k, id)))
      if writes.isEmpty then
        val v = tx.readVersion
        tx.rollback()
        log(Seq("B", id, from, reads.mkString(","), ""))
        log(Seq("C", id, System.currentTimeMillis(), v, 0))
      else
        tx.put("done", Array(id))
        // Before the commit, so that a killed server leaves it as unknown
        log(Seq("B", id, from, reads.mkString(","), writes.mkString(",")))
        val began = System.nanoTime()
        try
          val v = tx.commit()
          log(Seq("C", id, System.currentTimeMillis(), v, (System.nanoTime() - began) / 1000))
        catch
          case e: WvletLangException if e.statusCode == StatusCode.COMMIT_RESULT_UNKNOWN =>
            log(Seq("U", id, System.currentTimeMillis(), e.statusCode))
          case NonFatal(e) =>
            val code =
              e match
                case w: WvletLangException =>
                  w.statusCode.toString
                case _ =>
                  e.toString.takeWhile(_ != '\n')
            log(Seq("R", id, System.currentTimeMillis(), code))
      end if
      true
    catch
      case NonFatal(e) =>
        false
    end try

  end runOne

  private def dump(tables: KeyedTableStore, to: Path): Boolean =
    try
      val tx = tables.begin()
      try
        val rows =
          tx.scan("kv").map(r => s"K\t${r(0)}\t${r(1)}").toSeq ++
            tx.scan("done").map(r => s"D\t${r(0)}").toSeq
        Files.write(to, rows.asJava)
      finally
        tx.rollback()
      true
    catch
      case NonFatal(e) =>
        false

  private def check(clockMillis: Long, dump: Path, histories: Seq[Path]): Unit =
    val began     = mutable.LinkedHashMap.empty[String, Array[String]]
    val ended     = mutable.HashMap.empty[String, Array[String]]
    val latencies = mutable.ArrayBuffer.empty[Long]
    histories
      .flatMap(p => Files.readAllLines(p).asScala)
      .map(_.split("\t", -1))
      .foreach { f =>
        // The last line of a killed server may be cut
        if f(0) == "B" && f.length == 5 then
          began(f(1)) = f
        else if f.length >= 4 then
          ended(f(1)) = f
          if f(0) == "C" && f.length == 5 && f(4).toLong > 0 then
            latencies += f(4).toLong
      }
    val txns =
      began
        .values
        .map { f =>
          val end     = ended.get(f(1))
          val outcome =
            end.map(_(0)) match
              case Some("C") =>
                Outcome.Committed(end.get(3).toLong)
              case Some("R") =>
                Outcome.Refused
              case _ =>
                Outcome.Unknown
          Txn(
            f(1),
            f(3).split(",").map(_.split("=", 2)).map(r => r(0).toLong -> r(1)).toMap,
            f(4).split(",").filter(_.nonEmpty).map(_.toLong).toSet,
            f(2).toLong,
            end.fold(Long.MaxValue)(_(2).toLong),
            outcome
          )
        }
        .toSeq
    val rows  = Files.readAllLines(dump).asScala.map(_.split("\t"))
    val kept  = rows.filter(_(0) == "D").map(_(1)).toSet
    val last  = rows.filter(_(0) == "K").map(r => r(1).toLong -> r(2)).toMap
    val found = problems(txns, kept, last, clockMillis)

    val (readers, writers)  = txns.partition(_.writes.isEmpty)
    def isCommitted(t: Txn) = t.outcome.isInstanceOf[Outcome.Committed]
    val unknown             = writers.filter(_.outcome == Outcome.Unknown)
    println(
      s"acknowledged ${writers.count(isCommitted)}, refused ${writers.count(
          _.outcome == Outcome.Refused
        )}, " +
        s"unknown ${unknown.size} (${unknown.count(t => kept(t.id))} kept), reads ${readers.size}"
    )
    val refusals = ended.values.filter(_(0) == "R").groupBy(_(3)).map((k, v) => s"${k} ${v.size}")
    println(s"refusals: ${refusals.mkString(", ")}")
    latencies.sortInPlace()
    if latencies.nonEmpty then
      def at(q: Double) = latencies(((latencies.size - 1) * q).toInt) / 1000.0
      println(f"commit ms: p50 ${at(0.5)}%.2f, p95 ${at(0.95)}%.2f, p99 ${at(0.99)}%.2f")
    // The pauses between commits, the longest first
    val times  = writers.filter(isCommitted).map(t => (t.to, t.id.takeWhile(_ != '-'))).sorted
    val pauses = times
      .zip(times.drop(1))
      .map { case ((a, s), (b, t)) =>
        (b - a, a, s, t)
      }
    pauses
      .sortBy(-_._1)
      .take(8)
      .sortBy(_._2)
      .foreach((ms, at, s, t) => println(s"pause of ${ms} ms from ${at}: ${s} to ${t}"))
    println(s"problems: ${found.size}")
    found.take(20).foreach(p => println(s"  ${p}"))
    if found.nonEmpty then
      sys.exit(1)

  end check

end FailoverNode
