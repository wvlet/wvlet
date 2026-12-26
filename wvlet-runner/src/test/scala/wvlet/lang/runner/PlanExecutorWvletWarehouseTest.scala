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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.SourceIO
import wvlet.lang.engine.catalog.Warehouse

/**
  * Tables of a `wvlet` connector with a `warehouse` folder persist as Iceberg tables, in folders
  * other tools can read and write: the cases of [[WarehouseCases]], plus Iceberg's own
  */
class PlanExecutorWvletWarehouseTest extends WarehouseCases("warehouse"):
  override protected def openWarehouse(w: String): Warehouse = Warehouse(w)

  override protected def dataFiles(w: String, table: String): Set[String] =
    val dir = wvlet.uni.io.IOPath.parse(s"${w}/main/${table}/data")
    wvlet
      .uni
      .io
      .FileSystem
      .list(dir, wvlet.uni.io.ListOptions(recursive = true))
      .filterNot(wvlet.uni.io.FileSystem.isDirectory)
      .map(_.path)
      .toSet

  test("keep tables as Iceberg folders, and schemas as their parents") {
    val w = newWarehouse()
    run(w, "from [[1, 'a']] as t(id, name)\nsave to items\ndrop table items")
    SourceIO.existsFile(s"${w}/main/items") shouldBe false
    run(w, "from [[1, 'a']] as t(id, name)\nsave to items\nrename table items to items2")
    SourceIO.existsFile(s"${w}/main/items") shouldBe false
    SourceIO.existsFile(s"${w}/main/items2/metadata/version-hint.text") shouldBe true
    // Across schemas
    run(w, "create schema arch\nrename table items2 to arch.items3")
    SourceIO.existsFile(s"${w}/main/items2") shouldBe false
    run(w, "from arch.items3\ntest _.size should be 1")
  }

  test("check a table's constraints when appending to it by path") {
    val w = newWarehouse()
    run(
      w,
      """table acc = {
        |  id: int primary key
        |  email: string unique
        |  name: string not null
        |}
        |create table acc
        |append to acc (id, email, name) {
        |  from [[1, 'a', 'x']] as t(id, email, name)
        |}""".stripMargin
    )
    def rejected(row: String, message: String): Unit =
      val e = intercept[WvletLangException] {
        run(w, s"append to '${w}/main/acc' {\n  from [${row}] as t(id, email, name)\n}")
      }
      e.getMessage shouldContain message
    rejected("[2, 'b', null]", "NOT NULL")
    rejected("[null, 'b', 'y']", "NOT NULL")
    rejected("[1, 'b', 'y']", "unique")
    rejected("[2, 'a', 'y']", "unique")
    rejected("[2, 'b', 'y'], [2, 'c', 'z']", "unique")
    // NULLs don't collide in a unique column
    run(
      w,
      s"""append to '${w}/main/acc' {
         |  from [[2, null, 'y'], [3, null, 'z']] as t(id, email, name)
         |}""".stripMargin
    )
    run(w, "from acc\norder by id\nselect id\ntest _.rows should be [[1], [2], [3]]")
  }

  test("read the rows appended by path in the same session") {
    val w = newWarehouse()
    run(w, "from [[1]] as t(id)\nsave to live")
    // Every read lists the folder, so only a fresh listing sees the rows appended right before it
    run(
      w,
      s"""from live
         |test _.rows should be [[1]]
         |
         |append to '${w}/main/live' {
         |  from [[2]] as t(id)
         |}
         |
         |from live
         |order by id
         |test _.rows should be [[1], [2]]
         |
         |append to '${w}/main/live' {
         |  from [[3]] as t(id)
         |}
         |
         |from live
         |order by id
         |test _.rows should be [[1], [2], [3]]
         |
         |from live
         |select count(*) as n
         |test _.rows should be [[3]]""".stripMargin
    )
  }

  test("keep rows appended by path when a later append in the session checks keys") {
    val w = newWarehouse()
    run(
      w,
      """table acc = {
        |  id: int primary key
        |  email: string unique
        |  name: string not null
        |}
        |create table acc
        |append to acc (id, email, name) {
        |  from [[1, 'a', 'x']] as t(id, email, name)
        |}""".stripMargin
    )
    val e = intercept[WvletLangException] {
      run(
        w,
        s"""from acc
           |test _.size should be 1
           |
           |append to '${w}/main/acc' {
           |  from [[2, 'b', 'y']] as t(id, email, name)
           |}
           |
           |append to acc (id, email, name) {
           |  from [[2, 'c', 'z']] as t(id, email, name)
           |}""".stripMargin
      )
    }
    e.getMessage shouldContain "unique"
  }

  test("read the rows appended by path to a folder registered as a table") {
    val w = newWarehouse()
    run(w, "from [[1]] as t(id)\nsave to ext")
    val path = s"${w}/main/ext"
    run(
      newWarehouse(),
      s"""from ev
         |test _.rows should be [[1]]
         |
         |append to '${path}' {
         |  from [[2]] as t(id)
         |}
         |
         |from ev
         |order by id
         |test _.rows should be [[1], [2]]""".stripMargin,
      Map("tables" -> Map("ev" -> path))
    )
  }

  test("read new rows after saving by path in the session") {
    val w = newWarehouse()
    run(
      w,
      """from [[1, 'a']] as t(id, name)
        |save to t""".stripMargin
    )
    run(
      w,
      s"""from t
         |test _.size should be 1
         |
         |from [[7, 'z']] as t(id, name)
         |save to '${w}/main/t' with format: 'iceberg'
         |
         |from t
         |test _.rows should be [[7, 'z']]""".stripMargin
    )
  }

  test("read renamed columns after saving by path in the session") {
    val w = newWarehouse()
    run(
      w,
      """from [[1, 'a']] as t(id, name)
        |save to t""".stripMargin
    )
    run(
      w,
      s"""from t
         |test _.size should be 1
         |
         |from [[7, 'z']] as t(id, label)
         |save to '${w}/main/t' with format: 'iceberg'
         |
         |from t
         |test _.columns should be ['id', 'label']
         |test _.rows should be [[7, 'z']]""".stripMargin
    )
  }

  test("group by dropped keys after saving by path in the session") {
    val w = newWarehouse()
    run(
      w,
      """table t = {
        |  id: int primary key
        |  name: string not null
        |}
        |create table t
        |append to t (id, name) {
        |  from [[1, 'a']] as t(id, name)
        |}""".stripMargin
    )
    run(
      w,
      s"""from t
         |group by id, name
         |select id, name, count(*) as n
         |test _.size should be 1
         |
         |from [[1, 'a'], [1, 'b']] as t(id, name)
         |save to '${w}/main/t' with format: 'iceberg'
         |
         |from t
         |group by id, name
         |select id, name, count(*) as n
         |order by name
         |test _.rows should be [[1, 'a', 1], [1, 'b', 1]]""".stripMargin
    )
  }

  test("append without dropped constraints after saving by path in the session") {
    val w = newWarehouse()
    run(
      w,
      """table t = {
        |  id: int primary key
        |  name: string not null
        |}
        |create table t
        |append to t (id, name) {
        |  from [[1, 'a']] as t(id, name)
        |}""".stripMargin
    )
    run(
      w,
      s"""append to t (id, name) {
         |  from [[2, 'b']] as t(id, name)
         |}
         |
         |from [[1, 'a']] as t(id, name)
         |save to '${w}/main/t' with format: 'iceberg'
         |
         |append to t (id, name) {
         |  from [[1, null]] as t(id, name)
         |}
         |
         |from t
         |test _.size should be 2""".stripMargin
    )
  }

  test("change rows after saving other columns by path in the session") {
    val w = newWarehouse()
    run(
      w,
      """from [[1, 'a']] as t(id, name)
        |save to t""".stripMargin
    )
    run(
      w,
      s"""from [[7, 'z', 1], [8, 'y', 2]] as t(id, name, extra)
         |save to '${w}/main/t' with format: 'iceberg'
         |
         |from t
         |where id = 7
         |delete
         |
         |from t
         |select id, extra
         |test _.rows should be [[8, 2]]""".stripMargin
    )
  }

  test("delete with the columns another session saved") {
    val w = newWarehouse()
    run(w, "from [[1, 'a'], [2, 'b']] as t(id, name)\nsave to t")
    inSession(w) { q =>
      q("from t\ntest _.size should be 2")
      run(
        w,
        s"from [[7, 'z', 1], [8, 'y', 2]] as t(id, name, extra)\nsave to '${w}/main/t' with format: 'iceberg'"
      )
      q("""from t
          |where id = 7
          |delete""".stripMargin)
    }
    run(
      w,
      """from t
        |test _.columns should be ['id', 'name', 'extra']
        |test _.rows should be [[8, 'y', 2]]""".stripMargin
    )
  }

  test("update with the columns another session saved") {
    val w = newWarehouse()
    run(w, "from [[1, 'a'], [2, 'b']] as t(id, name)\nsave to t")
    inSession(w) { q =>
      q("from t\ntest _.size should be 2")
      run(
        w,
        s"from [[7, 'z', 1], [8, 'y', 2]] as t(id, name, extra)\nsave to '${w}/main/t' with format: 'iceberg'"
      )
      q("""append to t on id {
          |  from [[8, 'w']] as t(id, name)
          |}""".stripMargin)
    }
    run(
      w,
      """from t
        |order by id
        |test _.rows should be [[7, 'z', 1], [8, 'w', 2]]""".stripMargin
    )
  }

  for (statement, columns, rows) <- Seq(
      ("from t\nsave to t", "'id', 'name', 'extra'", "[1, 'a', 10], [2, 'b', 20]"),
      ("from t\nselect *\nsave to t", "'id', 'name', 'extra'", "[1, 'a', 10], [2, 'b', 20]"),
      ("from t\nwhere id = 1\ndelete", "'id', 'name', 'extra'", "[2, 'b', 20]"),
      (
        "append to t on id { from [[1, 'z']] as s(id, name) }",
        "'id', 'name', 'extra'",
        "[1, 'z', 10], [2, 'b', 20]"
      ),
      (
        "append to t on id when matched then update name = 'z' { from [[1]] as s(id) }",
        "'id', 'name', 'extra'",
        "[1, 'z', 10], [2, 'b', 20]"
      ),
      (
        "append to t { from [[3, 'c']] as s(id, name) }",
        "'id', 'name', 'extra'",
        "[1, 'a', 10], [2, 'b', 20], [3, 'c', null]"
      ),
      (
        "reshape t { add more: int }",
        "'id', 'name', 'extra', 'more'",
        "[1, 'a', 10, null], [2, 'b', 20, null]"
      )
    )
  do
    test(s"keep a column that another session added: ${statement.replace('\n', ' ')}") {
      val w = newWarehouse()
      run(w, "from [[1, 'a'], [2, 'b']] as t(id, name)\nsave to t")
      inSession(w) { q =>
        q("from t\ntest _.columns should be ['id', 'name']")
        run(
          w,
          """reshape t { add extra: int }
            |append to t on id {
            |  from [[1, 'a', 10], [2, 'b', 20]] as s(id, name, extra)
            |}""".stripMargin
        )
        q(statement)
      }
      run(
        w,
        s"""from t
           |order by id
           |test _.columns should be [${columns}]
           |test _.rows should be [${rows}]""".stripMargin
      )
    }

  end for

  test("save a folder to itself again and again, with the rows and columns others add") {
    val w     = newWarehouse()
    val path  = s"'${w}/main/t'"
    val saves = Seq(
      s"from ${path}\nsave to ${path} with format: 'iceberg'",
      s"from t\nsave to ${path} with format: 'iceberg'",
      s"from ${path}\nsave to t"
    )
    run(w, "from [[1, 'a']] as t(id, name)\nsave to t")
    inSession(w) { q =>
      saves.foreach(q)
      run(
        w,
        "reshape t { add extra: int }\nappend to t { from [[2, 'b', 20]] as s(id, name, extra) }"
      )
      saves.foreach(q)
      saves.foreach { save =>
        run(w, "append to t { from [[3, 'c', 30]] as s(id, name, extra) }")
        q(save)
        run(w, "from t\nwhere id = 3\ndelete")
        q(save)
      }
      q(s"from ${path}\nadd id + 1 as next\nsave to ${path} with format: 'iceberg'")
    }
    run(
      w,
      """from t
        |order by id
        |test _.columns should be ['id', 'name', 'extra', 'next']
        |test _.rows should be [[1, 'a', null, 2], [2, 'b', 20, 3]]""".stripMargin
    )
  }

  test("append without the constraints another session dropped") {
    val w = newWarehouse()
    run(
      w,
      """table t = {
        |  id: int primary key
        |  name: string not null
        |}
        |create table t
        |append to t (id, name) {
        |  from [[1, 'a'], [2, 'b']] as t(id, name)
        |}""".stripMargin
    )
    inSession(w) { q =>
      q("append to t (id, name) { from [[3, 'c']] as t(id, name) }")
      run(w, s"from [[1, 'a']] as t(id, name)\nsave to '${w}/main/t' with format: 'iceberg'")
      q("""append to t (id, name) {
          |  from [[1, null]] as t(id, name)
          |}""".stripMargin)
    }
    run(
      w,
      """from t
        |test _.size should be 2""".stripMargin
    )
  }

  test("read other columns saved by path to a folder registered as a table") {
    val w = newWarehouse()
    run(w, "from [[1, 'a']] as t(id, name)\nsave to ext")
    val path = s"${w}/main/ext"
    run(
      newWarehouse(),
      s"""from ev
         |test _.size should be 1
         |
         |from [[7, 'z']] as t(id, label)
         |save to '${path}' with format: 'iceberg'
         |
         |from ev
         |test _.columns should be ['id', 'label']
         |test _.rows should be [[7, 'z']]""".stripMargin,
      Map("tables" -> Map("ev" -> path))
    )
  }

  test("drop declared constraints when saving over a warehouse table by path") {
    val w = newWarehouse()
    run(
      w,
      """table decl = {
        |  id: int primary key
        |  name: string not null
        |}
        |create table decl""".stripMargin
    )
    run(
      w,
      s"""from [[1, 'a']] as t(id, name)
         |save to '${w}/main/decl' with format: 'iceberg'""".stripMargin
    )
    // The replaced table has no NOT NULL or primary key constraint left
    run(
      w,
      """append to decl (id, name) {
        |  from [[1, null]] as t(id, name)
        |}
        |from decl
        |test _.size should be 2""".stripMargin
    )
  }

  test("keep only the newest snapshots with keepSnapshots") {
    val w     = newWarehouse()
    val props = Map[String, Any]("keepSnapshots" -> 1)
    run(w, "from [[1]] as t(id)\nsave to snaps", props)
    val first = dataFiles(w, "snaps")
    run(w, "from [[2]] as t(id)\nsave to snaps", props)
    run(w, "from [[3]] as t(id)\nsave to snaps", props)
    // Only the current snapshot's file is left
    val files = dataFiles(w, "snaps")
    files.size shouldBe 1
    files.intersect(first) shouldBe Set.empty
    run(w, "from snaps\ntest _.rows should be [[3]]", props)
    // Copy-on-write delete and keyed append expire too
    run(w, "append to snaps {\n  from [[4]] as t(id)\n}", props)
    run(w, "from snaps\nwhere id = 3\ndelete", props)
    run(w, "append to snaps on id {\n  from [[4], [5]] as t(id)\n}", props)
    run(w, "from snaps\norder by id\ntest _.rows should be [[4], [5]]", props)
    // The keyed append wrote the updated and inserted rows in one file; the replaced ones expired
    dataFiles(w, "snaps").size shouldBe 1
    val bad = intercept[WvletLangException] {
      run(w, "from snaps", Map("keepSnapshots" -> 0))
    }
    bad.getMessage shouldContain "keepSnapshots"
  }

  test("keep schemas as folders") {
    val w = newWarehouse()
    run(
      w,
      """create schema sales
        |from [[1]] as t(id)
        |save to sales.orders""".stripMargin
    )
    SourceIO.isDirectory(s"${w}/sales/orders") shouldBe true
    run(w, "from sales.orders\ntest _.rows should be [[1]]")
    val e = intercept[WvletLangException] {
      run(w, "drop schema sales")
    }
    e.getMessage shouldContain "cascade"
    run(w, "drop schema sales with cascade: true")
    SourceIO.existsFile(s"${w}/sales") shouldBe false
    val missing = intercept[WvletLangException] {
      run(w, "from [[1]] as t(id)\nsave to nowhere.t")
    }
    missing.getMessage shouldContain "Schema not found"
  }

  test("refuse a warehouse table that a tables entry also names") {
    val w = newWarehouse()
    run(w, "from [[1]] as t(id)\nsave to dup")
    val e = intercept[WvletLangException] {
      run(w, "from dup", props = Map("tables" -> Map("dup" -> s"${w}/main/dup")))
    }
    e.getMessage shouldContain "both in the warehouse"
  }

end PlanExecutorWvletWarehouseTest
