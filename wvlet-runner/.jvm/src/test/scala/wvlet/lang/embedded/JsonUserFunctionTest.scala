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
package wvlet.lang.embedded

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.udf.JsonUserFunction
import wvlet.uni.test.UniTest

import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Functions whose host computes JSON batches, as the C API's callbacks do */
class JsonUserFunctionTest extends UniTest:
  private def withEngine[A](body: WvletEmbed => A): A = Using.resource(WvletEmbed.open())(body)

  private val rows = "from [[1, 'a b'], [2, 'c'], [3, null]] as t(id, text)"

  test("should send columnar batches and read a scalar answer") {
    val batches = ConcurrentLinkedQueue[String]()
    val f       =
      JsonUserFunction.fromSpec(
        """{"name":"label","params":[{"name":"id","type":"long"},{"name":"text","type":"string"}],"returns":"string"}"""
      ) { batch =>
        batches.add(batch)
        """["x1", null, "x3"]"""
      }
    withEngine { engine =>
      engine.registerFunction(f)
      engine.query(s"${rows} select label(id, text) as l").rows.map(_(0)) shouldBe
        IndexedSeq("x1", null, "x3")
    }
    batches.asScala.toSeq shouldBe Seq("""{"size":3,"columns":[[1,2,3],["a b","c",null]]}""")
  }

  test("should convert answers to the declared type") {
    val f =
      JsonUserFunction.fromSpec(
        """{"name":"d","params":[{"name":"x","type":"long"}],"returns":"date"}"""
      )(_ => """["2026-12-12", null, "2026-01-01"]""")
    withEngine { engine =>
      engine.registerFunction(f)
      engine.query(s"${rows} select d(id) as d").rows.map(r => String.valueOf(r(0))) shouldBe
        IndexedSeq("2026-12-12", "null", "2026-01-01")
    }
  }

  test("should read a table function's rows with their input rows") {
    val f =
      JsonUserFunction.fromSpec(
        """{"name":"pairs","params":[{"name":"id","type":"long"}],"columns":[{"name":"k","type":"string"},{"name":"v","type":"long"}]}"""
      )(_ => """{"inputRows":[0,0,2],"columns":[["a","b","c"],[10,11,30]]}""")
    withEngine { engine =>
      engine.registerFunction(f)
      engine.query(s"${rows} apply pairs(id) select id, k, v").rows shouldBe
        IndexedSeq(IndexedSeq(1L, "a", 10L), IndexedSeq(1L, "b", 11L), IndexedSeq(3L, "c", 30L))
    }
  }

  test("should fail a query with UDF_ERROR naming the function") {
    def failWith(answer: String => String): WvletLangException =
      val f =
        JsonUserFunction.fromSpec(
          """{"name":"bad","params":[{"name":"x","type":"long"}],"returns":"long"}"""
        )(answer)
      withEngine { engine =>
        engine.registerFunction(f)
        intercept[WvletLangException](engine.query(s"${rows} select bad(id)"))
      }
    val thrown = failWith(_ => throw RuntimeException("ValueError: boom"))
    thrown.statusCode shouldBe StatusCode.UDF_ERROR
    thrown.getMessage shouldContain "bad failed: ValueError: boom"
    failWith(_ => "[1, 2]").getMessage shouldContain "2 values for 3 rows"
    failWith(_ => """["x", 1, 2]""").getMessage shouldContain "bad returned"
    failWith(_ => "not json").statusCode shouldBe StatusCode.UDF_ERROR
  }

  test("should reject invalid specs") {
    def invalid(spec: String): String =
      val e = intercept[WvletLangException](JsonUserFunction.fromSpec(spec)(identity))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage
    invalid("[1]") shouldContain "not a JSON object"
    invalid("""{"params":[]}""") shouldContain "no name"
    invalid("""{"name":"f","params":[]}""") shouldContain "returns or columns"
    invalid("""{"name":"f","params":[{"name":"x"}],"returns":"long"}""") shouldContain
      "a name and a type"
  }

end JsonUserFunctionTest
