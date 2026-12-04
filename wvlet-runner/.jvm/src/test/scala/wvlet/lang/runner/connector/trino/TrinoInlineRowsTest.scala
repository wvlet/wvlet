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
package wvlet.lang.runner.connector.trino

import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.trino.TrinoConfig
import wvlet.lang.connector.trino.TrinoConnector
import wvlet.lang.model.DataType
import wvlet.lang.runner.federation.FederationShipping
import wvlet.lang.test.WvletDITest

/** Rows inlined into a Trino query as typed `VALUES` (small-side shipping) keep their values */
class TrinoInlineRowsTest extends WvletDITest:

  initDesign { d =>
    d.bindInstance[TestTrinoServer](new TestTrinoServer().withMemoryPlugin)
      .bindProvider { (server: TestTrinoServer) =>
        TrinoConfig(
          catalog = "memory",
          schema = "main",
          hostAndPort = server.address,
          useSSL = false,
          user = Some("test"),
          password = Some("")
        )
      }
  }

  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val types = Seq(
    DataType.LongType,
    DataType.DecimalType.of(38, 10),
    DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = false),
    DataType.DateType,
    DataType.StringType,
    DataType.BooleanType
  )

  private def read(sql: String): List[List[Option[String]]] =
    val names = (1 to types.size).map(i => s"c${i}")
    val trino = dep[TrinoConnector].asSqlConnector
    trino
      .execute(
        s"select ${names.map(n => s"cast(${n} as varchar)").mkString(", ")} from ${sql} as t(${names
            .mkString(", ")})"
      )
      .rows
      .map(_.values.toList)
      .toList

  test("should round-trip the type matrix through inline VALUES on Trino") {
    val rows = Seq(
      IndexedSeq[Any](
        9007199254740993L,
        "1234567890123456789012345678.0123456789",
        "2024-02-29 12:34:56.123456",
        "2024-02-29",
        "it's a \\ back'slash 日本",
        true
      ),
      IndexedSeq[Any](null, null, null, null, null, null),
      IndexedSeq[Any](-1L, "-0.0000000001", "1970-01-01 00:00:00", "1970-01-01", "", false)
    )
    read(FederationShipping.render(DBType.Trino, types, rows).get) shouldBe
      List(
        List(
          "9007199254740993",
          "1234567890123456789012345678.0123456789",
          "2024-02-29 12:34:56.123456",
          "2024-02-29",
          "it's a \\ back'slash 日本",
          "true"
        ).map(Some(_)),
        List.fill(6)(None),
        List("-1", "-0.0000000001", "1970-01-01 00:00:00.000000", "1970-01-01", "", "false").map(
          Some(_)
        )
      )
    // A typed empty relation has no rows
    read(FederationShipping.render(DBType.Trino, types, Nil).get) shouldBe Nil
  }

end TrinoInlineRowsTest
