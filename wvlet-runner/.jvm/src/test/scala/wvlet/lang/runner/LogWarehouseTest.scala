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
import wvlet.lang.compiler.SourceIO
import wvlet.lang.engine.catalog.Warehouse
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.vector.*

/**
  * Tables of a `wvlet` connector with an `lstore` folder persist in an L-Store database: the cases
  * of [[WarehouseCases]], plus versions, other writers, and conflicts
  */
class LogWarehouseTest extends WarehouseCases("lstore"):
  override protected def openWarehouse(w: String): Warehouse = LogWarehouse(w)

  override protected def dataFiles(w: String, table: String): Set[String] =
    val wh = LogWarehouse(w)
    wh.parts(table, wh.table(table).schema)._1.map(_.filePath).toSet

  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  private def rows(ids: Long*): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, ids)), ids.size)
  )

  private def ids(w: Warehouse, table: String): Seq[Long] = idsOf(w.table(table))

  private def idsOf(t: TableSource): Seq[Long] =
    t.scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long]))
      .toSeq
      .sorted

  test("commit each write at one catalog version, with files under data/<table_id>") {
    val w = newWarehouse()
    run(w, "from [[1], [2]] as t(id)\nsave to v")
    run(w, "append to v {\n  from [[3]] as t(id)\n}\nfrom v\nwhere id = 1\ndelete")
    val wh = LogWarehouse(w)
    // The catalog, then save to, append to, and delete
    wh.catalog.head shouldBe 3
    val id = wh.catalog.latest.tableId("v").get
    // The first file was in the folder of its transaction, until the delete wrote it again
    dataFiles(w, "v").foreach(_ shouldContain s"/data/${id}/")
    dataFiles(w, "v").size shouldBe 2
    // Every version is still readable
    wh.catalog.at(1).files(id).size shouldBe 1
    wh.catalog.at(2).files(id).size shouldBe 2
    run(w, "from v\norder by id\ntest _.rows should be [[2], [3]]")
  }

  test("read another writer's commits from the next statement on") {
    val w      = newWarehouse()
    val first  = LogWarehouse(w)
    val second = LogWarehouse(w)
    first.replace("t", schema, rows(1, 2))
    val (changed, dropped) = second.refresh()
    changed.map(_.name) shouldBe Seq("t")
    dropped shouldBe Nil
    ids(second, "t") shouldBe Seq(1L, 2L)
    second.refresh() shouldBe (Nil, Nil)
    first.append("t", schema, rows(3))
    idsOf(second.refresh()._1.head) shouldBe Seq(1L, 2L, 3L)
    first.drop("t")
    second.refresh() shouldBe (Nil, Seq("t"))
  }

  test("fail a copy-on-write rewrite after another writer appends, and keep save to serial") {
    val w      = newWarehouse()
    val first  = LogWarehouse(w)
    val second = LogWarehouse(w)
    first.replace("t", schema, rows(1, 2))
    val (parts, _) = second.parts("t", schema)
    first.append("t", schema, rows(3))
    val e = intercept[WvletLangException] {
      second.replaceFiles("t", schema, parts.map(_.filePath), rows(2))
    }
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    ids(first, "t") shouldBe Seq(1L, 2L, 3L)
    // A save to replaces whatever it sees when it commits
    second.replace("t", schema, rows(9))
    ids(first, "t") shouldBe Seq(9L)
  }

  test("keep lists, structs and maps through every kind of write") {
    val w                 = newWarehouse()
    def rows(ids: String) =
      s"""from [${ids}] as t(id)
         |select id, [id, null] as l, {a: id, d: ['2024-01-02'::date]} as s, map {"k": id} as m"""
        .stripMargin
    def expect(ids: Int*)(from: String = "nested") = run(
      w,
      s"""from ${from}
         |select id, l[1] as x, s.a as a, s.d[1]::string as d, m['k'] as k
         |order by id
         |test _.rows should be ${ids
          .map(i => s"[${i}, ${i}, ${i}, '2024-01-02', ${i}]")
          .mkString("[", ", ", "]")}""".stripMargin
    )
    run(w, s"${rows("[1], [2]")}\nsave to nested")
    run(w, s"append to nested {\n${rows("[3], [4]")}\n}")
    expect(1, 2, 3, 4)()
    run(w, "from nested where id = 2\ndelete")
    expect(1, 3, 4)()
    run(w, s"${rows("[4], [5]")}\nappend to nested on id")
    expect(1, 3, 4, 5)()
    run(w, "reshape nested {\n  add more: string\n  rename s as s2\n}")
    run(w, "reshape nested {\n  exclude more\n  rename s2 as s\n}")
    expect(1, 3, 4, 5)()
    run(w, "from nested\nwhere l[1] > 3\nsave to nested_copy")
    expect(4, 5)("nested_copy")
    LogWarehouse(w).checkNow().issues shouldBe Nil
  }

  test("refuse values in a nested column saved with only nulls or no elements") {
    val w = newWarehouse()
    run(w, "select 1 as id, [] as l, {a: null} as s\nsave to untyped")
    run(w, "append to untyped {\n  select 2 as id, [null] as l, {a: null} as s\n}")
    Seq("[10] as l, {a: null} as s", "[] as l, {a: 10} as s").foreach { columns =>
      intercept[WvletLangException](run(w, s"append to untyped {\n  select 3 as id, ${columns}\n}"))
        .getMessage shouldContain "can't hold the value 10"
    }
    run(w, "from untyped\ntest _.size should be 2")
  }

  test("report a column of a keyed append that the table doesn't have") {
    val w = newWarehouse()
    run(w, "from [[1, 'a']] as t(id, v)\nsave to keyed")
    intercept[WvletLangException](
      run(w, "from [[1, 'b', 'x']] as r(id, v, note)\nappend to keyed on id")
    ).getMessage shouldContain "Table keyed has no column note"
    run(w, "from [[1, 'b', 'x']] as r(id, v, note)\nexclude note\nappend to keyed on id")
    run(w, "from keyed\ntest _.rows should be [[1, 'b']]")
  }

  test("save the arrays of a JSON file with their type") {
    val w    = newWarehouse()
    val file = s"${w}-files/arrays.json"
    SourceIO.writeString(
      file,
      """[{"id": 1, "tags": [], "n": [1]}, {"id": 2, "tags": [], "n": []}]"""
    )
    run(w, s"from '${file}'\nselect id, tags, n\nsave to json_rows")
    run(w, "append to json_rows {\n  select 3 as id, [] as tags, [5, 6] as n\n}")
    run(w, "from json_rows\nwhere n[2] = 6\nselect id\ntest _.rows should be [[3]]")
    // No array had an element, so the column's type is unknown until the query names one
    intercept[WvletLangException](
      run(w, "append to json_rows {\n  select 4 as id, ['a'] as tags, [7] as n\n}")
    ).getMessage shouldContain "can't hold the value"
    run(w, s"from '${file}'\nselect id, tags::array[string] as tags\nsave to typed_rows")
    run(w, "append to typed_rows {\n  select 4 as id, ['a'] as tags\n}")
    run(w, "from typed_rows\nwhere tags[1] = 'a'\nselect id\ntest _.rows should be [[4]]")
  }

  test("keep schemas in the connector's database") {
    val w = newWarehouse()
    run(w, "from [[1]] as t(id)\nsave to main.k\nfrom k\ntest _.rows should be [[1]]")
    run(
      w,
      """create schema sales
        |from [[2]] as t(id)
        |save to sales.k
        |rename schema sales to crm
        |""".stripMargin
    )
    run(
      w,
      """from crm.k
        |test _.rows should be [[2]]
        |from k
        |test _.rows should be [[1]]
        |show schemas
        |where name != 'system'
        |test _.rows should be [['wvlet', 'crm'], ['wvlet', 'main']]
        |from system.schemas
        |select name
        |test _.rows should be [['main'], ['crm']]
        |""".stripMargin
    )
    val wh = LogWarehouse(w)
    wh.schemas shouldBe Seq("main", "crm")
    wh.tables.map(_.name).sorted shouldBe Seq("crm.k", "k")
    run(w, "drop schema crm with cascade: true")
    LogWarehouse(w).schemas shouldBe Seq("main")
  }

  test("refuse a connector with both a warehouse and an lstore folder") {
    val e = intercept[WvletLangException] {
      run(newWarehouse(), "from [[1]] as t(id)", Map("warehouse" -> newWarehouse()))
    }
    e.getMessage shouldContain "both warehouse and lstore"
  }

end LogWarehouseTest
