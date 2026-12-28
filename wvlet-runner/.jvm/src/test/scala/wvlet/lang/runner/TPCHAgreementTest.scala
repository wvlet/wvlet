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
package wvlet.lang.runner

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.runner.connector.trino.TestTrinoServer
import wvlet.uni.test.TestTag.Integration
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths

/**
  * The TPC-H queries return the same rows on Trino and Hive as on the Wvlet engine, all reading the
  * Parquet files of `spec/tpch/data`. Hive reads its copy in `HiveTestEnv.tpchFolder`
  */
class TPCHAgreementTest extends UniTest:
  import EngineAgreement.*

  private val data   = Paths.get("spec/tpch/data").toAbsolutePath
  private val tables = List(
    "customer",
    "lineitem",
    "nation",
    "orders",
    "part",
    "partsupp",
    "region",
    "supplier"
  )

  private val queries: List[(String, String)] = (1 to 22)
    .map(i => s"q${i}" -> Files.readString(Paths.get(s"spec/tpch/q${i}.wv")))
    .toList

  // Trino and Hive round the average and the quotient of decimals to a scale they derive
  private val roundedDecimals = Map("q1" -> "rounded", "q14" -> "rounded")

  private def wvletEngine = Engine(
    WvletEngineProfiles.of(Map("dataDir" -> "data")),
    path = "spec/tpch"
  )

  private def sqlType(wvletType: String): String =
    wvletType match
      case "long" =>
        "bigint"
      case "string" =>
        "varchar"
      case other =>
        other.replace('[', '(').replace(']', ')')

  /** Creates the tables over the files, with the columns that the Wvlet engine reads in them */
  private def createTables(connector: ConnectorConfig, schema: String)(
      statements: (String, String) => List[String]
  ): Unit =
    val wvlet = wvletEngine
    val other = Engine(profileOf(connector), path = "target/tpch-agreement/work")
    try
      other.execute(
        schema ::
          tables.flatMap { t =>
            val columns = wvlet.run(s"describe from ${t}").fold(e => fail(e), identity)
            statements(t, columns.map(c => s"${c(0)} ${sqlType(c(1).toString)}").mkString(", "))
          }
      )
    finally
      wvlet.close()
      other.close()

  /** `known` has the queries whose rows differ, which stays a failure when they agree again */
  private def compare(connector: ConnectorConfig, known: Map[String, String] = Map.empty): Unit =
    val wvlet = wvletEngine
    val other = Engine(profileOf(connector), path = "target/tpch-agreement/work")
    try
      val results = queries.map { (name, query) =>
        val expected = wvlet.run(query)
        val actual   = other.run(query)
        val rows     = expected.fold(e => fail(s"${name}: ${e}"), identity)
        write(s"target/tpch-agreement/${connector.name}/${name}.expected", List(text(expected)))
        write(s"target/tpch-agreement/${connector.name}/${name}.actual", List(text(actual)))
        val state =
          actual match
            case Left(e) =>
              e
            case Right(_) if canonical(actual) == canonical(expected) =>
              "same"
            case Right(other) if sameWhenRounded(rows, other) =>
              "rounded"
            case Right(_) =>
              "differs"
        info(s"${connector.name} ${name}: ${state} (${rows.size} rows)")
        name -> state
      }
      results.filter(_._2 != "same").toMap shouldBe known
    finally
      wvlet.close()
      other.close()
    end try

  end compare

  test("should give the same rows on Trino", Integration) {
    val metastore = Files.createTempDirectory("tpch-trino")
    val server    = TestTrinoServer().withIcebergPlugin(metastore)
    val connector = ConnectorConfig(
      name = "trino",
      `type` = "trino",
      user = Some("test"),
      password = Some(""),
      host = Some(server.address),
      catalog = Some("iceberg"),
      schema = Some("tpch"),
      properties = Map("useSSL" -> false)
    )
    try
      createTables(
        connector,
        s"create schema iceberg.tpch with (location = 'file://${metastore}/tpch')"
      )((t, columns) =>
        List(
          s"create table iceberg.tpch.${t} (${columns})",
          s"alter table iceberg.tpch.${t} execute add_files(" +
            s"location => 'file://${data}/${t}.parquet', format => 'PARQUET')"
        )
      )
      compare(connector, known = roundedDecimals)
    finally
      server.close()
  }

  test("should give the same rows on Hive", Integration) {
    if HiveTestEnv.address.isEmpty then
      skip(HiveTestEnv.missingMessage)
    val connector = HiveTestEnv.connectorConfig.copy(schema = Some("tpch"))
    createTables(connector.copy(schema = None), "create database if not exists tpch")(
      (t, columns) =>
        List(
          s"drop table if exists tpch.${t}",
          s"create external table tpch.${t} (${columns.replace("varchar", "string")}) " +
            s"stored as parquet location 'file:${HiveTestEnv.tpchFolder}/${t}'"
        )
    )
    compare(connector, known = roundedDecimals)
  }

end TPCHAgreementTest
