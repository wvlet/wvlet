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
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.vector.*
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths

/**
  * Replays the `mirror` traces of the Lean model (`formal/WvletFormal/Oltp/Mirror.lean`, exported
  * by `lake exe oltp-traces`) against L-Store: each attempt is one transaction block that rewrites
  * a mirrored table and records its cut in `reads`, and the `oltp_mirror` commit rule must accept
  * or reject it as the model does, leaving the model's version and rows
  */
class OltpMirrorConformanceTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64)))

  private lazy val cases  = section("mirror")
  private lazy val marked = section("mirrorMarks")

  private def section(name: String): List[Map[String, JSONValue]] =
    val path = Seq(
      "wvlet-oltp/.jvm/src/test/resources/wvlet/lang/oltp/oltp-traces.json",
      "../wvlet-oltp/.jvm/src/test/resources/wvlet/lang/oltp/oltp-traces.json"
    ).map(Paths.get(_)).find(Files.exists(_)).getOrElse(fail("oltp-traces.json is missing"))
    arr(obj(JSON.parse(Files.readString(path)))(name)).map(obj)

  private def obj(v: JSONValue): Map[String, JSONValue] =
    v match
      case JSONObject(entries) =>
        entries.toMap
      case other =>
        fail(s"Expected a JSON object: ${other.toJSON}")

  private def arr(v: JSONValue): List[JSONValue] =
    v match
      case JSONArray(elems) =>
        elems.toList
      case other =>
        fail(s"Expected a JSON array: ${other.toJSON}")

  private def num(v: JSONValue): Long =
    v match
      case JSONLong(n) =>
        n
      case other =>
        fail(s"Expected an integer: ${other.toJSON}")

  // The rows after applying the writes in order: the last write of a key wins
  private def applyWrites(
      rows: Map[Long, Long],
      writes: Seq[(Long, Option[Long])]
  ): Map[Long, Long] =
    writes.foldLeft(rows) { case (acc, (k, v)) =>
      v.fold(acc - k)(x => acc.updated(k, x))
    }

  private def rowsOf(w: LogWarehouse): Map[Long, Long] =
    val rows =
      w.table("m")
        .scan(ScanSpec())
        .flatMap(b =>
          (0 until b.size).map(i =>
            b.column(0).get(i).asInstanceOf[Long] -> b.column(1).get(i).asInstanceOf[Long]
          )
        )
        .toSeq
    rows.map(_._1).diff(rows.map(_._1).distinct) shouldBe Nil
    rows.toMap

  // Commits the mirror's rows at `version` as the subscriber of source `src`
  private def commit(
      w: LogWarehouse,
      version: Long,
      rows: Map[Long, Long],
      mark: Long = 0,
      base: Map[String, Long] = Map.empty,
      rebuild: Boolean = false
  ): Boolean =
    val sorted = rows.toSeq.sorted
    val batch  = Batch(
      Array(
        Vec.fromValues(PType.Int64, sorted.map(_._1)),
        Vec.fromValues(PType.Int64, sorted.map(_._2))
      ),
      sorted.size
    )
    w.beginTransaction()
    if rebuild then
      w.drop("m")
    w.replace(
      "m",
      schema,
      Seq(batch),
      Map(OltpMirror.sourceProperty -> "src", OltpMirror.versionProperty -> version.toString) ++
        Option.when(mark != 0)(OltpMirror.markProperty -> mark.toString)
    )
    w.recordReads(Map(OltpMirror.readsKey("src") -> version) ++ base)
    val landed =
      try
        w.endTransaction(publish = true)
        true
      catch
        case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
          false
    w.refresh()
    landed

  end commit

  test("should have traces") {
    (cases.size > 50) shouldBe true
  }

  test("should accept or reject every traced batch as the model does, with its rows") {
    cases.foreach { c =>
      val name = c("name").toJSON
      val log  = arr(c("log")).map(ws =>
        arr(ws).map { w =>
          val kv = arr(w)
          num(kv(0)) -> (
            kv(1) match
              case _: JSONNull =>
                None
              case v =>
                Some(num(v))
          )
        }
      )
      val root =
        s"target/engine-lstore-oltp-mirror-conformance/${System.nanoTime()}-${scala
            .util
            .Random
            .nextInt(1000000)}"
      val w = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
      commit(w, 0, Map.empty) shouldBe true
      arr(c("attempts"))
        .map(obj)
        .zip(arr(c("results")).map(obj))
        .zipWithIndex
        .foreach { case ((a, e), i) =>
          val landed =
            a.get("batch") match
              case Some(ft) =>
                val Seq(f, t) = arr(ft).map(num)
                // Built on the rows L-Store holds now: a stale cursor f still reads them
                val next = applyWrites(rowsOf(w), log.slice(f.toInt, t.toInt).flatten)
                commit(w, t, next)
              case None =>
                val t = num(a("reseed"))
                commit(w, t, applyWrites(Map.empty, log.take(t.toInt).flatten))
          val expectedRows = arr(e("rows")).map(r => arr(r).map(num)).map(r => r(0) -> r(1))
          val props        = w.catalog.latest.tableNamed("m").get._2.properties
          (s"${name} #${i}", landed) shouldBe (s"${name} #${i}", e("applied") == JSONBoolean(true))
          (s"${name} #${i}", props(OltpMirror.versionProperty).toLong) shouldBe
            (s"${name} #${i}", num(e("cursor")))
          (s"${name} #${i}", rowsOf(w).toSeq.sorted) shouldBe (s"${name} #${i}", expectedRows)
        }
    }
  }

  test("should land the cuts of a store's copies as the model does") {
    (marked.size > 30) shouldBe true
    marked.foreach { c =>
      val name   = c("name").toJSON
      val stores = arr(c("stores")).map(log =>
        arr(log)
          .map(arr)
          .map { entry =>
            num(entry(0)) ->
              arr(entry(1))
                .map(arr)
                .map(kv =>
                  num(kv(0)) -> (
                    kv(1) match
                      case _: JSONNull =>
                        None
                      case v =>
                        Some(num(v))
                  )
                )
          }
      )
      def markAt(log: List[(Long, List[(Long, Option[Long])])], v: Long): Option[Long] =
        if v == 0 then
          Some(0L)
        else
          log.lift(v.toInt - 1).map(_._1)
      val root = s"target/engine-lstore-oltp-mirror-conformance/marks-${System.nanoTime()}"
      val w    = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
      commit(w, 0, Map.empty) shouldBe true
      def held =
        val (id, row) = w.catalog.latest.tableNamed("m").get
        val version   = row.properties(OltpMirror.versionProperty).toLong
        (id, version, OltpMirror.markOf(row.properties))
      arr(c("attempts"))
        .map(obj)
        .zip(arr(c("results")).map(obj))
        .zipWithIndex
        .foreach { case ((a, e), i) =>
          val log              = stores(num(a("store")).toInt)
          val (id, now, mark)  = held
          val List(base, read) = a.get("base").fold(List(now, mark))(b => arr(b).map(num))
          val landed           =
            a.get("batch") match
              case Some(ft) =>
                val Seq(f, t) = arr(ft).map(num)
                // The subscriber compares what it read with its store; L-Store checks it is still so
                markAt(log, base).contains(read) &&
                commit(
                  w,
                  t,
                  applyWrites(rowsOf(w), log.slice(f.toInt, t.toInt).flatMap(_._2)),
                  markAt(log, t).get,
                  OltpMirror.baseReads(id, base, read)
                )
              case None =>
                val t = num(a("rebuild"))
                commit(
                  w,
                  t,
                  applyWrites(Map.empty, log.take(t.toInt).flatMap(_._2)),
                  markAt(log, t).get,
                  rebuild = true
                )
          val at              = s"${name} #${i}"
          val (_, version, m) = held
          (at, landed) shouldBe (at, e("applied") == JSONBoolean(true))
          (at, version, m) shouldBe (at, num(e("cursor")), num(e("mark")))
          (at, rowsOf(w).toSeq.sorted) shouldBe
            (at, arr(e("rows")).map(r => arr(r).map(num)).map(r => r(0) -> r(1)))
        }
    }
  }

end OltpMirrorConformanceTest
