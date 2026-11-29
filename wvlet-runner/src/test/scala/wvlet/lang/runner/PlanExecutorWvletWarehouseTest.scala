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
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.engine.catalog.IcebergWriter
import wvlet.lang.engine.catalog.Warehouse
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Vec
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/**
  * Tables of a `wvlet` connector with a `warehouse` folder persist as Iceberg tables. Each `run`
  * opens a new session, so a test reads back what an earlier session wrote. Runs on JVM, Node.js,
  * and Native.
  */
class PlanExecutorWvletWarehouseTest extends UniTest:
  private def newWarehouse(): String =
    s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def profileOf(warehouse: String, props: Map[String, Any] = Map.empty): Profile = Profile(
    "test",
    List(
      ConnectorConfig(
        name = "wvlet",
        `type` = "wvlet",
        default = true,
        properties = props + ("warehouse" -> warehouse)
      )
    )
  )

  private def run(warehouse: String, query: String, props: Map[String, Any] = Map.empty): Unit =
    val profile  = profileOf(warehouse, props)
    val workEnv  = WorkEnv(".", logLevel = LogLevel.WARN)
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List("."), workEnv = workEnv, dbType = DBType.Wvlet)
    )
    val unit          = CompilationUnit.fromWvletString(query)
    val compileResult = compiler.compileSingleUnit(unit)
    compileResult.reportAllErrors
    val ctx = compileResult
      .context
      .withCompilationUnit(unit)
      .withDebugRun(true)
      .newContext(Symbol.NoSymbol)
    val provider = SqlConnectorProvider(profile)
    try
      val executor = PlanExecutor(provider, profile, workEnv)
      val result   = executor.execute(ExecutionPlanner.plan(unit, ctx), ctx)
      result.getError.foreach(e => throw e)
    finally
      provider.close()

  end run

  test("keep saved tables across sessions") {
    val w = newWarehouse()
    run(
      w,
      """from [[1, 'a'], [2, 'b']] as t(id, name)
        |save to items""".stripMargin
    )
    SourceIO.existsFile(s"${w}/main/items/metadata/version-hint.text") shouldBe true
    run(
      w,
      """from items
        |order by id
        |test _.rows should be [[1, 'a'], [2, 'b']]
        |
        |from [[3, 'c']] as t(id, name)
        |append to items""".stripMargin
    )
    run(
      w,
      """from items
        |order by id
        |test _.rows should be [[1, 'a'], [2, 'b'], [3, 'c']]
        |
        |from [[9, 'z']] as t(id, name)
        |save to items""".stripMargin
    )
    run(w, "from items\ntest _.rows should be [[9, 'z']]")
  }

  test("delete and update rows with copy-on-write") {
    val w = newWarehouse()
    run(
      w,
      """from [[1, 'a'], [2, 'b']] as t(id, name)
        |save to cow
        |
        |from [[3, 'c']] as t(id, name)
        |append to cow
        |
        |from cow
        |where id = 1
        |delete
        |
        |from [[3, 'C'], [4, 'd']] as t(id, name)
        |append to cow on id""".stripMargin
    )
    run(
      w,
      """from cow
        |order by id
        |test _.rows should be [[2, 'b'], [3, 'C'], [4, 'd']]
        |
        |from cow
        |where id > 100
        |delete
        |
        |truncate cow
        |from cow
        |test _.size should be 0""".stripMargin
    )
  }

  test("keep declared defaults and constraints across sessions") {
    val w = newWarehouse()
    run(
      w,
      """table decl = {
        |  id: int primary key
        |  name: string not null
        |  active: boolean = true
        |}
        |create table decl
        |append to decl (id, name) {
        |  from [[1, 'a']] as t(id, name)
        |}""".stripMargin
    )
    run(
      w,
      """append to decl (id, name) {
        |  from [[2, 'b']] as t(id, name)
        |}
        |from decl
        |order by id
        |test _.rows should be [[1, 'a', true], [2, 'b', true]]""".stripMargin
    )
    // The primary key reaches join estimates through the table source
    wvlet.lang.engine.catalog.Warehouse(w).table("decl").uniqueKeys shouldBe Seq(Seq("id"))
    val dup = intercept[WvletLangException] {
      run(w, "append to decl (id, name) {\n  from [[1, 'x']] as t(id, name)\n}")
    }
    dup.getMessage shouldContain "unique"
    val nn = intercept[WvletLangException] {
      run(w, "append to decl (id, name) {\n  from [[5, null]] as t(id, name)\n}")
    }
    nn.getMessage shouldContain "NOT NULL"
    run(w, "drop table decl")
    SourceIO.existsFile(s"${w}/main/decl") shouldBe false
  }

  test("group the rows whose unique column is NULL as a GROUP BY does") {
    val w = newWarehouse()
    run(
      w,
      """table users = {
        |  id: int primary key
        |  email: string unique
        |  nm: string
        |}
        |create table users
        |append to users (id, email, nm) {
        |  from [[1, 'a', 'x'], [2, null, 'y'], [3, null, 'z']] as t(id, email, nm)
        |}""".stripMargin
    )
    run(
      w,
      """from users
        |group by email, nm
        |select email, nm, count(*) as n
        |order by nm
        |test _.rows should be [['a', 'x', 1], [null, 'y', 1], [null, 'z', 1]]""".stripMargin
    )
    run(
      w,
      """from users
        |select id, count(*) over (partition by email) as n
        |order by id
        |test _.rows should be [[1, 1], [2, 2], [3, 2]]""".stripMargin
    )
    val users = wvlet.lang.engine.catalog.Warehouse(w).table("users")
    users.noNulls("id") shouldBe true
    users.noNulls("email") shouldBe false
  }

  test("group the NULL keys that another writer added past a NOT NULL constraint") {
    val w = newWarehouse()
    run(
      w,
      """table pk = {
        |  id: int primary key
        |  nm: string
        |}
        |create table pk
        |append to pk (id, nm) {
        |  from [[1, 'x']] as t(id, nm)
        |}""".stripMargin
    )
    // Another engine doesn't know the constraints, which are in a wvlet table property
    val pk    = Warehouse(w).table("pk")
    val types = pk.schema.fields.map(_.ptype)
    IcebergWriter.append(
      pk.path,
      pk.schema,
      Seq(
        Batch(
          Array(Vec.fromValues(types(0), Seq(null, null)), Vec.fromValues(types(1), Seq("y", "z"))),
          2
        )
      )
    )
    run(
      w,
      s"""from pk
         |group by id, nm
         |select id, nm, count(*) as n
         |order by nm
         |test _.rows should be [[1, 'x', 1], [null, 'y', 1], [null, 'z', 1]]""".stripMargin
    )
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

  test("alter warehouse tables") {
    val w = newWarehouse()
    run(
      w,
      """from [[1, 'pen'], [2, 'book']] as t(id, name)
        |save to goods
        |
        |reshape goods {
        |  add price: double
        |  rename name as item
        |}""".stripMargin
    )
    run(
      w,
      """from goods
        |order by id
        |test _.columns should be ['id', 'item', 'price']
        |test _.rows should be [[1, 'pen', null], [2, 'book', null]]
        |
        |from [[3, 'cup', 1.5]] as t(id, item, price)
        |append to goods
        |
        |reshape goods {
        |  exclude item
        |}""".stripMargin
    )
    run(
      w,
      """from goods
        |order by id
        |test _.rows should be [[1, null], [2, null], [3, 1.5]]""".stripMargin
    )
  }

  test("find reshaped columns ignoring case") {
    val w = newWarehouse()
    run(
      w,
      """from [[1, 2]] as t(a, b)
        |save to cases
        |reshape cases {
        |  exclude A
        |  cast B as long
        |}""".stripMargin
    )
    run(w, "from cases\ntest _.columns should be ['b']\ntest _.rows should be [[2]]")
  }

  private def dataFiles(w: String, table: String): Set[String] =
    val dir = wvlet.uni.io.IOPath.parse(s"${w}/main/${table}/data")
    wvlet
      .uni
      .io
      .FileSystem
      .list(dir, wvlet.uni.io.ListOptions(recursive = true))
      .filterNot(wvlet.uni.io.FileSystem.isDirectory)
      .map(_.path)
      .toSet

  test("rename warehouse tables") {
    val w = newWarehouse()
    run(
      w,
      """table ren = {
        |  id: int
        |  name: string not null
        |}
        |create table ren
        |append to ren {
        |  from [[1, 'a']] as t(id, name)
        |}
        |append to ren {
        |  from [[2, 'b']] as t(id, name)
        |}
        |rename table ren to ren2""".stripMargin
    )
    SourceIO.existsFile(s"${w}/main/ren") shouldBe false
    run(
      w,
      """from ren2
        |order by id
        |test _.rows should be [[1, 'a'], [2, 'b']]""".stripMargin
    )
    // The declared constraints move with the table
    val nn = intercept[WvletLangException] {
      run(w, "append to ren2 {\n  from [[3, null]] as t(id, name)\n}")
    }
    nn.getMessage shouldContain "NOT NULL"
    val dup = intercept[WvletLangException] {
      run(w, "from [[1]] as t(id)\nsave to other\nrename table ren2 to other")
    }
    dup.getMessage shouldContain "already exists"
    // Across schemas
    run(w, "create schema arch\nrename table ren2 to arch.ren3")
    SourceIO.existsFile(s"${w}/main/ren2") shouldBe false
    run(w, "from arch.ren3\ntest _.size should be 2")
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

  test("skip data files a delete can't touch") {
    val w = newWarehouse()
    run(w, "from [[1, 'a'], [2, 'b']] as t(id, name)\nsave to skip")
    val first = dataFiles(w, "skip")
    run(w, "append to skip {\n  from [[3, 'c'], [4, 'd']] as t(id, name)\n}")
    val second = dataFiles(w, "skip") -- first
    second.size shouldBe 1
    // Zero the second file's data pages, keeping its footer: reading any of its rows would fail.
    // Statistics show no row of it has id 1, so the delete never reads it
    val path   = wvlet.uni.io.IOPath.parse(second.head)
    val bytes  = wvlet.uni.io.FileSystem.readBytes(path)
    val footer =
      java
        .nio
        .ByteBuffer
        .wrap(bytes, bytes.length - 8, 4)
        .order(java.nio.ByteOrder.LITTLE_ENDIAN)
        .getInt
    java.util.Arrays.fill(bytes, 4, bytes.length - 8 - footer, 0.toByte)
    wvlet.uni.io.FileSystem.writeBytes(path, bytes)
    run(w, "from skip\nwhere id = 1\ndelete")
    // Keyed appends skip it by the incoming keys too
    run(w, "append to skip on id {\n  from [[2, 'B']] as t(id, name)\n}")
    run(
      w,
      """from skip
        |where id <= 2
        |test _.rows should be [[2, 'B']]""".stripMargin
    )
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
