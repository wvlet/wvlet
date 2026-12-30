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
package wvlet.lang.embedded

import wvlet.lang.api.WvletLangException
import wvlet.uni.io.FileSystem
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths

/** Runs `spec/bindings/cases.json`, which every language binding runs too, in one engine */
class BindingCasesTest extends UniTest:
  private val cases =
    JSON.parse(Files.readString(Paths.get("spec/bindings/cases.json"))) match
      case JSONArray(cs) =>
        cs.collect { case c: JSONObject =>
          c
        }
      case other =>
        throw IllegalStateException(s"Not an array: ${other}")

  private val dir    = FileSystem.createTempDirectory("wvlet-bindings").path
  private val engine = WvletEmbed.open(
    WvletEmbedConfig(dir).withDatabase("mydb"),
    Some(QueryHistory.in(s"${dir}/history"))
  )

  override def afterAll: Unit = engine.close()

  private def textOf(c: JSONObject, name: String): Option[String] = c
    .get(name)
    .collect { case JSONString(s) =>
      s
    }

  cases.foreach { c =>
    test(textOf(c, "name").get) {
      val query   = textOf(c, "query").get
      val options = WvletQueryOptions.fromJson(
        JSONObject(c.v.filter((k, _) => k == "params" || k == "language")).toJSON
      )
      c.get("error") match
        case Some(e: JSONObject) =>
          val error    = intercept[WvletLangException](engine.query(query, options))
          val position = error.sourceLocation.position
          error.statusCode.name shouldBe textOf(e, "statusCode").get
          e.get("line")
            .foreach {
              case line if line.toJSON == "null" =>
                position.isEmpty shouldBe true
              case line =>
                line.toJSON shouldBe position.line.toString
            }
          e.get("column").foreach(l => l.toJSON shouldBe position.column.toString)
        case _ =>
          val r = engine.query(query, options)
          JSONArray(
            r.columns.map(x => JSONArray(IndexedSeq(JSONString(x.name), JSONString(x.typeName))))
          ).toJSON shouldBe c.get("columns").get.toJSON
          JSON.parse(r.toJson).asInstanceOf[JSONObject].get("rows").get.toJSON shouldBe
            c.get("rows").get.toJSON
    }
  }

  test("should have every case in the query history") {
    engine.close()
    val reader = WvletEmbed.open(WvletEmbedConfig(dir).withHistory(false))
    try
      reader.query("import database 'history' as history")
      val rows = reader.query("from history.queries order by id select query, error_code").rows
      rows.map(_.toVector) shouldBe
        cases.map { c =>
          val error = c
            .get("error")
            .collect { case e: JSONObject =>
              textOf(e, "statusCode").get
            }
          Vector(textOf(c, "query").get, error.orNull)
        }
    finally
      reader.close()
  }

end BindingCasesTest
