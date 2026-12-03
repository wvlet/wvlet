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
package wvlet.lang.engine.catalog

import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import scala.io.Source
import scala.util.Using

/**
  * Replays the traces of the Lean model of the L-Store catalog (formal/, exported by `lake exe
  * log-catalog-traces`). The model proves that a read at N of the versioned rows equals replaying
  * batches 1..N, and that the group committer's record, replayed without validation, equals
  * committing its transactions one by one. For each traced case this test commits the batches,
  * compares which transactions are accepted and what a read at every seq sees, and checks that a
  * follower replaying the records reads the same.
  */
class LogCatalogConformanceTest extends UniTest:

  private val cases: List[Map[String, JSONValue]] =
    val text =
      Using.resource(
        Source.fromInputStream(
          getClass.getResourceAsStream("/wvlet/lang/engine/catalog/log-catalog-traces.json")
        )
      )(_.mkString)
    arr(obj(JSON.parse(text))("cases")).map(obj)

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

  private def str(v: JSONValue): String =
    v match
      case JSONString(s) =>
        s
      case other =>
        fail(s"Expected a JSON string: ${other.toJSON}")

  private def num(v: JSONValue): Long =
    v match
      case JSONLong(n) =>
        n
      case other =>
        fail(s"Expected a JSON number: ${other.toJSON}")

  private def bool(v: JSONValue): Boolean =
    v match
      case JSONBoolean(b) =>
        b
      case other =>
        fail(s"Expected a JSON boolean: ${other.toJSON}")

  private def id(v: JSONValue): LogId =
    arr(v).map(num) match
      case List(seq, tx, ord) =>
        LogId(seq, tx.toInt, ord.toInt)
      case other =>
        fail(s"Expected [seq, tx, ord]: ${other}")

  private def op(v: JSONValue): LogOp =
    val m = obj(v)
    str(m("op")) match
      case "create" =>
        LogOp.Create(str(m("name")))
      case "drop" =>
        LogOp.Drop(id(m("table")))
      case "rename" =>
        LogOp.Rename(id(m("table")), str(m("name")))
      case "append" =>
        LogOp.Append(id(m("table")))
      case other =>
        fail(s"Unknown operation: ${other}")

  private def expectedRead(v: JSONValue): (Long, CatalogRead) =
    val m      = obj(v)
    val tables = arr(m("tables")).map { t =>
      arr(t) match
        case List(i, n) =>
          (id(i), str(n))
        case other =>
          fail(s"Expected [id, name]: ${other}")
    }
    val files = arr(m("files")).map { f =>
      arr(f) match
        case List(i, t) =>
          (id(i), id(t))
        case other =>
          fail(s"Expected [id, table]: ${other}")
    }
    (num(m("seq")), CatalogRead(tables, files))

  // The model lists rows in the order they were added; a catalog may list them in any order
  private def sorted(r: CatalogRead): CatalogRead = CatalogRead(
    r.tables.sortBy(_._1),
    r.files.sortBy(_._1)
  )

  test("the fixture covers the scenarios") {
    (cases.size > 200) shouldBe true
    cases.map(c => str(c("name"))) shouldContain "recreate a dropped name"
  }

  test("should commit and read every traced case as the model does") {
    for (c, index) <- cases.zipWithIndex do
      val label    = s"case ${index} (${str(c("name"))})"
      val batches  = arr(c("batches")).map(b => arr(b).map(tx => arr(tx).map(op)))
      val catalog  = ReferenceLogCatalog()
      val accepted = batches.map(catalog.commit)
      val expected = arr(c("accepted")).map(b => arr(b).map(bool))
      if accepted != expected then
        fail(s"${label}: accepted ${accepted}, but the model accepts ${expected}")

      val follower = ReferenceLogCatalog()
      catalog.log.foreach(follower.replay)

      for r <- arr(c("reads")) do
        val (seq, want) = expectedRead(r)
        val got         = sorted(catalog.read(seq))
        if got != sorted(want) then
          fail(s"${label}: the read at ${seq} is ${got}, but the model reads ${sorted(want)}")
        sorted(follower.read(seq)) shouldBe got
  }

end LogCatalogConformanceTest
