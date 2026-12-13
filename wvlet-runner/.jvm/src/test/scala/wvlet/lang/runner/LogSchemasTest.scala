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
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.engine.catalog.lstore.LogFeature
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** Schemas of an L-Store database: `create`, `drop`, and `rename schema`, and `prod.<schema>.t` */
class LogSchemasTest extends UniTest:
  private def newWarehouse(): String =
    s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def withEngine[A](body: WvletEmbed => A): A =
    val e = WvletEmbed.open(".")
    try body(e)
    finally e.close()

  private def rows(e: WvletEmbed, q: String): Seq[Seq[Any]] = e.query(q).rows

  private def head(path: String): Long = LogWarehouse.open(path).head

  private def withProd[A](body: (WvletEmbed, String) => A): A = withEngine { e =>
    val prod = newWarehouse()
    e.query(s"create database '${prod}' as prod")
    e.query("from [[1, 'a']] as t(id, name)\nsave to prod.main.orders")
    body(e, prod)
  }

  private def statusOf(body: => Any): StatusCode =
    intercept[WvletLangException] {
      body
    }.statusCode

  test("create a schema and read and write its tables as prod.<schema>.<table>") {
    withProd { (e, prod) =>
      e.query("create schema prod.sales")
      e.query("from [[10, 'x'], [20, 'y']] as t(id, name)\nsave to prod.sales.orders")
      rows(e, "from prod.sales.orders\norder by id\nselect id") shouldBe Seq(Seq(10L), Seq(20L))
      // prod.t and prod.main.t still name the table of main
      rows(e, "from prod.orders\nselect id") shouldBe Seq(Seq(1L))
      rows(e, "from prod.main.orders\nselect id") shouldBe Seq(Seq(1L))
      e.query("from [[30, 'z']] as t(id, name)\nappend to prod.sales.orders")
      rows(e, "from prod.sales.orders\nagg _.count as n") shouldBe Seq(Seq(3L))

      rows(e, "show schemas in prod") shouldBe
        Seq(Seq("prod", "main"), Seq("prod", "sales"), Seq("prod", "system"))
      rows(e, "show tables in prod.sales") shouldBe Seq(Seq("orders"))
      rows(e, "from prod.system.schemas\nselect name") shouldBe Seq(Seq("main"), Seq("sales"))
      rows(e, "from prod.system.tables\norder by schema\nselect schema, name") shouldBe
        Seq(Seq("main", "orders"), Seq("sales", "orders"))
      // The first schema adds reader feature `schemas` for good
      LogWarehouse.open(prod).protocol.readerFeatures shouldContain LogFeature.Schemas.name

      // Another session reads the schema's tables back
      withEngine { other =>
        other.query(s"import database '${prod}' as prod")
        rows(other, "from prod.sales.orders\nagg _.count as n") shouldBe Seq(Seq(3L))
      }
    }
  }

  test("refuse an existing, reserved, or missing schema") {
    withProd { (e, _) =>
      e.query("create schema prod.sales")
      statusOf(e.query("create schema prod.sales")) shouldBe StatusCode.SCHEMA_ALREADY_EXISTS
      statusOf(e.query("create schema prod.SALES")) shouldBe StatusCode.SCHEMA_ALREADY_EXISTS
      e.query("create schema prod.sales if not exists")
      statusOf(e.query("create schema prod.main")) shouldBe StatusCode.SCHEMA_ALREADY_EXISTS
      statusOf(e.query("create schema prod.information_schema")) shouldBe
        StatusCode.INVALID_ARGUMENT
      statusOf(e.query("from [[1]] as t(id)\nsave to prod.missing.t")) shouldBe
        StatusCode.SCHEMA_NOT_FOUND
      statusOf(e.query("drop schema prod.missing")) shouldBe StatusCode.SCHEMA_NOT_FOUND
      e.query("drop schema prod.missing if exists")
      statusOf(e.query("drop schema prod.main")) shouldBe StatusCode.NOT_IMPLEMENTED
      // A schema named as an imported database would hide it after use prod
      e.query(s"create database '${newWarehouse()}' as dev")
      statusOf(e.query("create schema prod.dev")) shouldBe StatusCode.INVALID_ARGUMENT
      statusOf(e.query("rename schema prod.sales to dev")) shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  test("drop a schema, with its tables in one commit only with cascade") {
    withProd { (e, prod) =>
      e.query("create schema prod.sales")
      e.query("from [[1]] as t(id)\nsave to prod.sales.a")
      e.query("from [[2]] as t(id)\nsave to prod.sales.b")
      statusOf(e.query("drop schema prod.sales")) shouldBe StatusCode.INVALID_ARGUMENT
      val before = head(prod)
      e.query("drop schema prod.sales with cascade: true")
      head(prod) shouldBe before + 1
      rows(e, "show schemas in prod") shouldBe Seq(Seq("prod", "main"), Seq("prod", "system"))
      statusOf(e.query("from prod.sales.a")) shouldBe StatusCode.TABLE_NOT_FOUND
      // An empty schema drops without cascade
      e.query("create schema prod.empty")
      e.query("drop schema prod.empty")
      rows(e, "from prod.system.schemas\nselect name") shouldBe Seq(Seq("main"))
    }
  }

  test("drop a schema with cascade inside a transaction block") {
    withProd { (e, prod) =>
      e.query("create schema prod.sales")
      e.query("from [[1]] as t(id)\nsave to prod.sales.a")
      val before = head(prod)
      e.query("""transaction {
          |  from [[2]] as t(id)
          |  save to prod.sales.b
          |
          |  drop schema prod.sales with cascade: true
          |
          |  from [[3, 'c']] as t(id, name)
          |  append to prod.main.orders
          |}""".stripMargin)
      head(prod) shouldBe before + 1
      rows(e, "from prod.system.schemas\nselect name") shouldBe Seq(Seq("main"))
      rows(e, "from prod.system.tables\nselect name") shouldBe Seq(Seq("orders"))
    }
  }

  test("commit writes to several schemas at one version") {
    withProd { (e, prod) =>
      e.query("create schema prod.sales")
      val before = head(prod)
      e.query("""transaction {
          |  create schema prod.crm
          |
          |  from [[2, 'b']] as t(id, name)
          |  append to prod.main.orders
          |
          |  from prod.main.orders
          |  select id
          |  save to prod.sales.order_ids
          |
          |  from [[1]] as t(id)
          |  save to prod.crm.customers
          |}""".stripMargin)
      head(prod) shouldBe before + 1
      rows(e, "from prod.sales.order_ids\norder by id") shouldBe Seq(Seq(1L), Seq(2L))
      rows(e, "from prod.crm.customers") shouldBe Seq(Seq(1L))
      // Time travel covers every schema
      statusOf(e.query(s"from prod.sales.order_ids at version ${before}")) shouldBe
        StatusCode.TABLE_NOT_FOUND
    }
  }

  test("take a schema's table as <schema>.<table> in set_retention and rewrite_files") {
    withProd { (e, _) =>
      e.query("create schema prod.sales")
      e.query("from [[1]] as t(id)\nsave to prod.sales.orders")
      e.query("from [[2]] as t(id)\nappend to prod.sales.orders")
      def content(q: String): String = e.query(s"${q}\nselect content").rows.head.head.toString
      content("call prod.set_retention(table: 'sales.orders', versions: 3)") shouldContain
        "\"versions\":3"
      content("call prod.rewrite_files('sales.orders', sort_by: 'id')") shouldContain
        "\"files_after\":1"
      rows(e, "from prod.sales.orders\norder by id\nselect id") shouldBe Seq(Seq(1L), Seq(2L))
    }
  }

  test("rename a schema, and its tables move with it") {
    withProd { (e, prod) =>
      e.query("create schema prod.sales")
      e.query("from [[1]] as t(id)\nsave to prod.sales.a")
      val before = head(prod)
      e.query("rename schema prod.sales to crm")
      head(prod) shouldBe before + 1
      rows(e, "from prod.crm.a") shouldBe Seq(Seq(1L))
      statusOf(e.query("from prod.sales.a")) shouldBe StatusCode.TABLE_NOT_FOUND
      rows(e, s"from prod.sales.a at version ${before}") shouldBe Seq(Seq(1L))
      // The new name may repeat the database
      e.query("rename schema prod.crm to prod.marts")
      rows(e, "from prod.marts.a") shouldBe Seq(Seq(1L))
      statusOf(e.query("rename schema prod.marts to other.x")) shouldBe StatusCode.INVALID_ARGUMENT
      statusOf(e.query("rename schema prod.main to x")) shouldBe StatusCode.INVALID_ARGUMENT
      e.query("create schema prod.taken")
      statusOf(e.query("rename schema prod.marts to taken")) shouldBe
        StatusCode.SCHEMA_ALREADY_EXISTS
    }
  }

  test("move a table across schemas and restore one into another schema") {
    withProd { (e, _) =>
      e.query("create schema prod.sales")
      e.query("rename table prod.main.orders to prod.sales.orders")
      rows(e, "from prod.sales.orders\nselect id") shouldBe Seq(Seq(1L))
      statusOf(e.query("from prod.main.orders")) shouldBe StatusCode.TABLE_NOT_FOUND
      // The same name may exist in each schema
      e.query("from [[2]] as t(id)\nsave to prod.main.orders")
      e.query("drop table prod.sales.orders")
      rows(e, "from prod.system.dropped_tables\nselect name, schema") shouldBe
        Seq(Seq("orders", "sales"))
      // A restore finds the dropped table by its schema, and the target's schema wins
      e.query("restore table prod.sales.orders as prod.main.restored")
      rows(e, "from prod.main.restored\nselect id") shouldBe Seq(Seq(1L))
      rows(e, "from prod.main.orders\nselect id") shouldBe Seq(Seq(2L))
    }
  }

  test("name a schema's tables <schema>.<table> after use") {
    withProd { (e, _) =>
      e.query("use prod")
      e.query("create schema sales")
      e.query("from [[5]] as t(id)\nsave to sales.t")
      rows(e, "from sales.t") shouldBe Seq(Seq(5L))
      rows(e, "from prod.sales.t") shouldBe Seq(Seq(5L))
      rows(e, "show tables in sales") shouldBe Seq(Seq("t"))
      e.query("use database wvlet")
    }
  }

  test("check a database with schemas") {
    withProd { (e, _) =>
      e.query("create schema prod.sales")
      e.query("from [[1]] as t(id)\nsave to prod.sales.a")
      e.query("rename schema prod.sales to crm")
      rows(e, "call prod.check()\nselect status") shouldBe Seq(Seq("ok"))
    }
  }

  test("key the tables of the connector's database <schema>.<table>") {
    val root = newWarehouse()
    val w    = LogWarehouse(root)
    val col  = Schema(IndexedSeq(Field("id", PType.Int64)))
    val one  = Seq(Batch(Array(Vec.fromValues(PType.Int64, Seq(1L))), 1))
    w.createSchema("s")
    w.schemas shouldBe Seq("main", "s")
    intercept[WvletLangException](w.createSchema("a.b")).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
    w.replace("s.t", col, one)
    w.replace("t", col, one)
    w.tables.map(_.name).sorted shouldBe Seq("s.t", "t")
    w.exists("main.t") shouldBe true
    w.exists("S.t") shouldBe true
    // Another writer renames the schema: the next refresh moves the table's key
    val other = LogWarehouse(root)
    other.renameSchema("s", "u")
    val (changed, dropped) = w.refresh()
    changed.map(_.name) shouldBe Seq("u.t")
    dropped shouldBe Seq("s.t")
  }

end LogSchemasTest
