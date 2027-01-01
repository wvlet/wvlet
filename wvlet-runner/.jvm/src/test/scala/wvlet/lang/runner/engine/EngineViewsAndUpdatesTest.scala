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
package wvlet.lang.runner.engine

import wvlet.lang.embedded.QueryLanguage
import wvlet.lang.embedded.WvletEmbed
import wvlet.uni.test.UniTest

/** Views, updates of table rows, and in-memory databases of one session of the Wvlet engine */
class EngineViewsAndUpdatesTest extends UniTest:

  private def withSession[A](setup: String*)(body: WvletEmbed => A): A =
    val db = WvletEmbed.open(".")
    try
      setup.foreach(db.query)
      body(db)
    finally
      db.close()

  extension (db: WvletEmbed)
    private def rows(query: String): List[List[Any]] =
      db.query(query)
        .rows
        .map(
          _.toList
            .map(v =>
              if v == null then
                null
              else
                v.toString
            )
        )
        .toList

    private def failure(query: String): String = intercept[Exception](db.query(query)).getMessage

  private val items = "from [[1, 'pen', 10], [2, 'book', 20]] as t(id, name, price)\nsave to items"

  test("read the rows a view's tables have when the view is read") {
    withSession(items, "from items where price >= 10 select id, name save as view v") { db =>
      db.rows("from v order by id") shouldBe List(List("1", "pen"), List("2", "book"))
      db.query("append to items { from [[3, 'cup', 30]] as t(id, name, price) }")
      db.rows("from v where id = 3 select v.name") shouldBe List(List("cup"))
      db.rows("from v agg _.count as n") shouldBe List(List("3"))
      // In a join with itself and in a subquery
      db.rows("from v as a join v as b on a.id = b.id select a.id, b.name order by a.id")
        .size shouldBe 3
      db.rows("from items where id in (from v where name = 'cup' select id) select price") shouldBe
        List(List("30"))
      db.query("select count(*) as n from v", QueryLanguage.Sql).rows.head.head.toString shouldBe
        "3"
    }
  }

  test("read a view through models, other views, and CTEs") {
    withSession(
      items,
      "from items select id, price save as view v",
      "from v where id = 2 save as view w"
    ) { db =>
      db.rows("model m = { from w }\nfrom m") shouldBe List(List("2", "20"))
      db.rows("with x as { from w } from x select price") shouldBe List(List("20"))
      // A CTE of the view's name hides the view, and one of its table's name doesn't change it
      db.rows("with v as { from [[7]] as t(a) } from v") shouldBe List(List("7"))
      db.rows("with items as { from [[7]] as t(a) } from w select id") shouldBe List(List("2"))
      // The inner view is looked up when the outer one is read
      db.query("from items where id < 0 select id, price save as view v")
      db.rows("from w") shouldBe Nil
      db.failure("from w save as view v") shouldContain "reads itself"
    }
  }

  test("read a table by its qualified name when a CTE has the same name") {
    withSession(items, "import ':memory:' as raw", "save to raw.items { from [[5]] as t(id) }") {
      db =>
        for language <- List(QueryLanguage.Wvlet, QueryLanguage.Sql) do
          def ids(wv: String, sql: String): List[String] =
            db.query(
                if language == QueryLanguage.Sql then
                  sql
                else
                  wv
                ,
                language
              )
              .rows
              .map(_.head.toString)
              .toList
              .sorted
          // The CTE reads the table it is named after, once or shared by two readers
          ids(
            "with items as { from raw.items select id } from items",
            "with items as (select id from raw.items) select id from items"
          ) shouldBe List("5")
          ids(
            "with items as { from raw.items select id } from items concat { from items }",
            "with items as (select id from raw.items) select id from items union all select id from items"
          ) shouldBe List("5", "5")
          // The CTE doesn't hide the table
          ids(
            "with items as { from [[7]] as t(id) } from items concat { from raw.items }",
            "with items as (select 7 as id) select id from items union all select id from raw.items"
          ) shouldBe List("5", "7")
          ids(
            "with items as { from [[7]] as t(id) } from items where id not in (from raw.items select id)",
            "with items as (select 7 as id) select id from items where id not in (select id from raw.items)"
          ) shouldBe List("7")
          // An unqualified name still means the CTE, also in a subquery
          ids(
            "with items as { from [[2]] as t(id) } from raw.items where id > (from items select id.max)",
            "with items as (select 2 as id) select id from raw.items where id > (select max(id) from items)"
          ) shouldBe List("5")
          ids(
            "with items as { from [[5]] as t(id) } from raw.items where id in (from items select id)",
            "with items as (select 5 as id) select id from raw.items where id in (select id from items)"
          ) shouldBe List("5")
    }
  }

  test("read a CTE in another letter case than its definition, next to a declared table") {
    withSession(items) { db =>
      db.rows("""table items in wvlet.main = { id: int }
          |
          |with Items as { from [[7]] as t(id) }
          |from items""".stripMargin) shouldBe List(List("7"))
    }
  }

  test("keep a view's columns and its models") {
    withSession(
      items,
      "model cheap = { from items where price < 15 }\nfrom cheap save as view v",
      "reshape items { add color: string }"
    ) { db =>
      db.rows("from v") shouldBe List(List("1", "pen", "10"))
      db.query("reshape items { exclude name }")
      db.failure("from v") shouldContain "name"
    }
  }

  test("name the tables of sql text and of a table's version once, when the view is made") {
    withSession(items, "import ':memory:' as mem", "save to mem.items { from [[5]] as t(a) }") {
      db =>
        db.query("from sql\"select id from items\" save as view v")
        db.query("use mem")
        db.rows("from wvlet.main.v order by id") shouldBe List(List("1"), List("2"))
        db.query("use wvlet")
        db.failure("from sql\"select * from v\" save as view v") shouldContain "reads itself"
    }
    val path = s"target/engine-views/${System.nanoTime()}"
    withSession(
      s"create database '${path}' as stored",
      "import ':memory:' as mem",
      "use stored",
      items,
      "from items at version 1 select id save as view mem.v",
      "use mem"
    ) { db =>
      db.rows("from v order by id") shouldBe List(List("1"), List("2"))
    }
  }

  test("list views as views and drop them") {
    withSession(items, "from items save as view v") { db =>
      db.rows("show tables") shouldBe List(List("items"), List("v"))
      db.rows(
        "from information_schema.tables order by table_name select table_name, table_type"
      ) shouldBe List(List("items", "BASE TABLE"), List("v", "VIEW"))
      db.failure("drop table v") shouldContain "drop view"
      db.failure("drop view items") shouldContain "drop table"
      db.query("drop view v")
      db.failure("from v") shouldContain "not found"
      db.failure("drop view v") shouldContain "not found"
      db.query("drop view v if exists")
    }
  }

  test("refuse writes to a view and a view over a table") {
    withSession(items, "from items save as view v") { db =>
      List(
        "from [[1]] as t(id) save to v",
        "append to v { from [[1, 'a', 2]] as t(id, name, price) }",
        "from v where id = 1 delete",
        "from v update price = 1",
        "truncate v",
        "reshape v { exclude name }"
      ).foreach(q => db.failure(q) shouldContain "view")
      db.failure("from items save as view items") shouldContain "already exists"
    }
  }

  test("refuse a view in a stored database") {
    val path = s"target/engine-views/${System.nanoTime()}"
    withSession(s"create database '${path}' as stored", items) { db =>
      db.failure("from items save as view stored.v") shouldContain "only in memory"
      db.query("from items save to stored.kept")
      db.failure("from stored.kept update price = 1") shouldContain "not supported"
      // A view in memory may read a stored table, and means the same table after use
      db.query("from stored.kept select id save as view v")
      db.query("from items save as view own")
      db.query("use stored")
      db.rows("from wvlet.main.own agg _.count as n") shouldBe List(List("2"))
      db.query("use wvlet")
      db.rows("from v order by id") shouldBe List(List("1"), List("2"))
    }
  }

  test("update the matching rows from their old values") {
    withSession(items) { db =>
      db.query("from items where id = 2 update price = price + 1, name = name.upper")
      db.rows("from items") shouldBe List(List("1", "pen", "10"), List("2", "BOOK", "21"))
      // Both read the row as it was
      db.query("from items update id = price, price = id")
      db.rows("from items") shouldBe List(List("10", "pen", "1"), List("21", "BOOK", "2"))
      // A NULL condition matches no row, and a value is computed only for the rows it goes to
      db.query("from items where null::boolean update price = 0")
      db.query("from items where price > 1 update id = 10 / (price - 1)")
      db.rows("from items select id") shouldBe List(List("10"), List("10"))
      db.query(
        "from items where price = 1 update name = null, price = (from items select price.max)"
      )
      db.rows("from items select name, price") shouldBe List(List(null, "2"), List("BOOK", "2"))
      // One decision for a row, however many columns it assigns
      val values = (1 to 200).map(i => s"[${i}, 0, 0]").mkString("[", ", ", "]")
      db.query(s"save to many { from ${values} as t(i, a, b) }")
      db.query("from many where random() < 0.5 update a = 1, b = many.i - many.i + 1")
      db.rows("from many where a is null or a != b") shouldBe Nil
      db.failure("from items update nothing = 1") shouldContain "nothing"
      db.failure("from items update id = 1, ID = 2") shouldContain "twice"
    }
  }

  test("take NaN as one key in an append to a table in memory") {
    withSession(
      "table u = {\n  x: double primary key\n  v: int\n}\ncreate table u",
      "append to u { from [['nan'::double, 1]] as t(x, v) }"
    ) { db =>
      db.query("append to u on x { from [['nan'::double, 2]] as t(x, v) }")
      db.rows("from u select v") shouldBe List(List("2"))
      db.failure("append to u { from [['nan'::double, 3]] as t(x, v) }") shouldContain
        "Duplicate value (NaN)"
    }
  }

  test("keep the constraints and column types in an update") {
    withSession(
      "table u = {\n  id: int primary key\n  name: string not null\n}\ncreate table u",
      "append to u { from [[1, 'a'], [2, 'b']] as t(id, name) }"
    ) { db =>
      db.failure("from u update id = 1") shouldContain "unique"
      db.failure("from u where id = 1 update name = null") shouldContain "NOT NULL"
      db.query("from u update id = id + 1")
      db.rows("from u") shouldBe List(List("2", "a"), List("3", "b"))
      db.query("from u where id = 2 update id = '9'")
      db.rows("from u select id + 1 as x") shouldBe List(List("10"), List("4"))
    }
  }

  test("refuse an update of an in-memory table in a transaction block") {
    val path = s"target/engine-views/${System.nanoTime()}"
    withSession(s"create database '${path}' as stored", items) { db =>
      db.failure("transaction {\n  from items update price = 0\n}") shouldContain
        "transaction block"
      db.rows("from items select price order by price") shouldBe List(List("10"), List("20"))
    }
  }

  test("import in-memory databases") {
    withSession(items, "import ':memory:' as mem", "import ':memory:' as other") { db =>
      db.query("save to mem.items { from [[5]] as t(a) }")
      db.query("save to other.items { from [[6]] as t(a) }")
      db.rows("from mem.items") shouldBe List(List("5"))
      db.rows("from other.main.items") shouldBe List(List("6"))
      db.rows("from items select id order by id") shouldBe List(List("1"), List("2"))
      db.rows("show tables in mem") shouldBe List(List("items"))
      db.rows("show databases").count(_ == List("mem")) shouldBe 1
      db.query("from mem.items update a = 8")
      db.query("from mem.items save as view mem.v")
      db.query("use mem")
      db.rows("from v") shouldBe List(List("8"))
      db.rows("show tables in main") shouldBe List(List("items"), List("v"))
      db.failure("save to mem.typo.t { from [[1]] as t(a) }") shouldContain "has only main"
      db.query("save to made_here { from [[1]] as t(a) }")
      db.query("use wvlet")
      db.rows("from mem.made_here") shouldBe List(List("1"))
      db.rows("from mem.v") shouldBe List(List("8"))
      db.failure("import ':memory:' as mem") shouldContain "already"
      db.failure("create schema mem.s") shouldContain "only the schema main"
      db.failure("import ':memory:' as x with read_only: true") shouldContain "no options"
    }
  }

end EngineViewsAndUpdatesTest
