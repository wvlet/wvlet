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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.embedded.QueryLanguage
import wvlet.lang.embedded.WvletEmbed

/** DDL statements in SQL text on the Wvlet engine, and how information_schema names the results */
class SqlDdlTest extends LogDatabaseFixture:
  private def withEngine[A](body: WvletEmbed => A): A =
    val e = WvletEmbed.open(".")
    try body(e)
    finally e.close()

  // Tables in memory, and tables of a stored database
  private def inEachStorage(body: WvletEmbed => Unit): Unit =
    withEngine(body)
    withEngine { e =>
      e.query(s"create database '${newWarehouse()}' as prod")
      e.query("use prod")
      body(e)
    }

  private def sql(e: WvletEmbed, q: String): Seq[Seq[Any]] = e.query(q, QueryLanguage.Sql).rows

  private def statusOf(body: => Any): StatusCode =
    intercept[WvletLangException] {
      body
    }.statusCode

  test("should create, alter, and drop a table") {
    inEachStorage { e =>
      sql(e, "create table seed (id bigint, name varchar)")
      sql(e, "select * from seed") shouldBe Seq.empty
      e.query("from [[1, 'a']] as t(id, name) append to seed")
      sql(e, "alter table seed add column age integer")
      sql(e, "select id, name, age from seed") shouldBe Seq(Seq(1L, "a", null))
      sql(e, "alter table seed drop column age")
      sql(e, "alter table seed rename to renamed")
      sql(e, "select * from renamed") shouldBe Seq(Seq(1L, "a"))
      statusOf(sql(e, "select * from seed")) shouldBe StatusCode.TABLE_NOT_FOUND
      sql(e, "drop table renamed")
      statusOf(sql(e, "select * from renamed")) shouldBe StatusCode.TABLE_NOT_FOUND
    }
  }

  test("should read a table created earlier in the same SQL text") {
    withEngine { e =>
      sql(e, "create table seed (id bigint); select count(*) from seed") shouldBe Seq(Seq(0L))
    }
  }

  test("should refuse to change a missing table, unless the statement allows it") {
    inEachStorage { e =>
      statusOf(sql(e, "alter table missing rename to other")) shouldBe StatusCode.TABLE_NOT_FOUND
      statusOf(sql(e, "drop table missing")) shouldBe StatusCode.TABLE_NOT_FOUND
      sql(e, "alter table if exists missing rename to other")
      sql(e, "drop table if exists missing")
    }
  }

  test("should create and drop a schema, and list it in information_schema") {
    inEachStorage { e =>
      def schemas = sql(
        e,
        "select schema_name from information_schema.schemata where schema_name = 'sales'"
      )
      sql(e, "create schema sales")
      schemas shouldBe Seq(Seq("sales"))
      statusOf(sql(e, "create schema sales")) shouldBe StatusCode.SCHEMA_ALREADY_EXISTS
      sql(e, "create schema if not exists sales")
      sql(e, "drop schema sales")
      schemas shouldBe Seq.empty
    }
  }

  test("should list tables under their own catalog and schema in information_schema") {
    withEngine { e =>
      e.query(s"create database '${newWarehouse()}' as prod")
      sql(e, "create schema analytics")
      sql(e, "create schema prod.sales")
      for t <- Seq("t", "analytics.t", "prod.main.t", "prod.sales.t") do
        sql(e, s"create table ${t} (id bigint)")
      val names = Seq(
        Seq("memory", "analytics", "t"),
        Seq("memory", "main", "t"),
        Seq("prod", "main", "t"),
        Seq("prod", "sales", "t")
      )
      for view <- Seq("tables", "columns") do
        sql(
          e,
          s"""select table_catalog, table_schema, table_name from information_schema.${view}
             |order by table_catalog, table_schema""".stripMargin
        ) shouldBe names
      sql(
        e,
        "select catalog_name, schema_name from information_schema.schemata order by 1, 2"
      ) shouldBe names.map(_.take(2))
      // The listed names read the tables
      for Seq(c, s, t) <- names do
        sql(e, s"select count(*) from ${c}.${s}.${t}") shouldBe Seq(Seq(0L))
    }
  }

end SqlDdlTest
