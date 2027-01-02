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
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.engine.catalog.Warehouse
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Vec
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/**
  * Tables of a `wvlet` connector with a warehouse persist: each `run` opens a new session, so a
  * test reads back what an earlier session wrote. The cases here hold for every warehouse, the
  * connector property `property` names; subclasses add their backend's own. Runs on JVM, Node.js,
  * and Native.
  */
abstract class WarehouseCases(property: String) extends UniTest:
  protected def newWarehouse(): String =
    s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  /** The warehouse in folder `w`, as a session opens it */
  protected def openWarehouse(w: String): Warehouse

  /** The paths of table `table`'s current data files */
  protected def dataFiles(w: String, table: String): Set[String]

  protected def profileOf(warehouse: String, props: Map[String, Any] = Map.empty): Profile =
    Profile(
      "test",
      List(
        ConnectorConfig(
          name = "wvlet",
          `type` = "wvlet",
          default = true,
          properties = props + (property -> warehouse)
        )
      )
    )

  protected def run(warehouse: String, query: String, props: Map[String, Any] = Map.empty): Unit =
    inSession(warehouse, props)(_(query))

  /** Runs queries in one session, each compiled when it runs */
  protected def inSession(warehouse: String, props: Map[String, Any] = Map.empty)(
      body: (String => Unit) => Unit
  ): Unit =
    val profile  = profileOf(warehouse, props)
    val workEnv  = WorkEnv(".", logLevel = LogLevel.WARN)
    val provider = SqlConnectorProvider(profile)
    // The executor holds the session
    val executor = PlanExecutor(provider, profile, workEnv)
    try
      body { query =>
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
        val result = executor.execute(ExecutionPlanner.plan(unit, ctx), ctx)
        result.getError.foreach(e => throw e)
      }
    finally
      executor.close()
      provider.close()

  end inSession

  test(
    "read each value under its own column after a save that reorders, inserts, or retypes columns"
  ) {
    def check(second: String, expected: String): Unit =
      val w               = newWarehouse()
      val read            = "select id, amount::string as amount, note"
      def rows(r: String) = s"from t\n${read}\norder by id\ntest _.rows should be ${r}"
      val row             = "from [[1, 10, 'x']] as t(id, amount, note)"
      run(w, s"${row}\nsave to t")
      run(w, s"${row}\n${second}\nsave to t\n\n${rows(s"[${expected}]")}")
      run(w, rows(s"[${expected}]"))
      run(w, s"from t\nwhere note = 'x'\nselect id\ntest _.rows should be [[1]]")
      // Files written by later statements beside the first one
      run(w, s"from t\nselect 2 as id, amount, note\nappend to t(id, amount, note)")
      run(
        w,
        "from [[2, 'y']] as s(id, note)\nappend to t on id\n  when matched then update note = new.note"
      )
      run(w, rows(s"[${expected}, [2, '10', 'y']]"))
      run(w, "from t\nwhere id = 1\ndelete")
      run(w, rows("[[2, '10', 'y']]"))

    check("select note, id, amount", "[1, '10', 'x']")
    check("select id, true as added, amount, note", "[1, '10', 'x']")
    check("select id, amount.to_string as amount, note", "[1, '10', 'x']")
  }

  test("never lose a value appended to a column saved with only nulls") {
    val w = newWarehouse()
    run(w, "from [[1]] as t(id)\nselect id, null as b\nsave to only_nulls")
    try
      run(w, "from [[2, 'x']] as s(id, b)\nappend to only_nulls")
      run(w, "from only_nulls\nwhere b = 'x'\nselect id\ntest _.rows should be [[2]]")
    catch
      case e: WvletLangException =>
        e.getMessage shouldContain "can't hold the value x"
    run(w, "from [[3, null]] as s(id, b)\nappend to only_nulls")
  }

  test("keep binary columns of a table and a Parquet file, and read them as text when asked to") {
    val w    = newWarehouse()
    val file = s"${w}-files/bin.parquet"
    run(w, "from [[1, 'ab'], [2, null]] as t(id, s)\nselect id, s::binary as b\nsave to bins")
    run(w, s"from bins\nsave to '${file}'")
    def typeOfB(from: String, tpe: String, props: Map[String, Any] = Map.empty) = run(
      w,
      s"from ${from}\nwhere b = 'ab'\nselect id, typeof(b) as t, b.to_string as s\ntest _.rows should be [[1, '${tpe}', 'ab']]",
      props
    )
    typeOfB("bins", "BLOB")
    typeOfB(s"'${file}'", "BLOB")
    typeOfB(s"'${file}'", "VARCHAR", Map("binaryAsString" -> true))
    // Tables of a data folder read it the same way
    typeOfB("bin", "BLOB", Map("dataDir" -> s"${w}-files"))
    typeOfB("bin", "VARCHAR", Map("dataDir" -> s"${w}-files", "binaryAsString" -> true))
    // The table's own column type wins
    typeOfB("bins", "BLOB", Map("binaryAsString" -> true))
  }

  test("keep saved tables across sessions") {
    val w = newWarehouse()
    run(
      w,
      """from [[1, 'a'], [2, 'b']] as t(id, name)
        |save to items""".stripMargin
    )
    openWarehouse(w).exists("items") shouldBe true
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

  test("match a NaN key with a NaN key in keyed appends and merges") {
    val w = newWarehouse()
    run(w, "from [['nan'::double, 1], [2.0, 2]] as t(x, v)\nsave to nans")
    run(w, "from [['nan'::double, 10]] as t(x, v)\nappend to nans on x")
    run(w, "from nans\nselect v\norder by v\ntest _.rows should be [[2], [10]]")
    run(
      w,
      """from [['nan'::double, 20], [3.0, 3]] as t(x, v)
        |append to nans on x
        |  when matched then update v = new.v
        |  when unmatched then insert""".stripMargin
    )
    run(w, "from nans\nselect v\norder by v\ntest _.rows should be [[2], [3], [20]]")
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

  test("draw random() of a delete once per row, and a random sample once, over several files") {
    val w                   = newWarehouse()
    def values(file: Int)   = (1 to 100).map(i => s"[${file * 1000 + i}]").mkString("[", ", ", "]")
    def size(expected: Int) = run(w, s"from drawn\ntest _.size should be ${expected}")
    run(w, s"from ${values(0)} as t(id)\nsave to drawn")
    (1 to 4).foreach(f => run(w, s"from ${values(f)} as t(id)\nappend to drawn"))
    dataFiles(w, "drawn").size shouldBe 5
    run(w, "from drawn\nwhere id = { from drawn select id order by random() limit 1 }\ndelete")
    size(499)
    run(w, "from drawn\nwhere id in (from drawn select id order by random() limit 10)\ndelete")
    size(489)
    // Conditions that every draw decides alike
    run(w, "from drawn\nwhere random() < 0 or id = 1\ndelete")
    run(w, "from drawn\nwhere id = 1\ntest _.size should be 0")
    run(w, "from drawn\nwhere random() < 1\ndelete")
    size(0)
  }

  test("merge rows into a warehouse table with when clauses") {
    val w = newWarehouse()
    run(
      w,
      """from [[1, 'a', 10], [2, 'b', 20]] as t(id, name, visits)
        |save to merged
        |
        |from [[3, 'c', 30]] as t(id, name, visits)
        |append to merged
        |
        |from [[1, 'a', 5, false], [3, 'c', 0, true], [4, 'd', 1, false]]
        |  as t(id, name, visits, gone)
        |append to merged on id
        |  when matched and new.gone then delete
        |  when matched then update visits = merged.visits + new.visits
        |  when unmatched then insert""".stripMargin
    )
    run(
      w,
      """from merged
        |order by id
        |test _.rows should be [[1, 'a', 15], [2, 'b', 20], [4, 'd', 1]]
        |
        |from [[4, 'D', 0]] as t(id, name, visits)
        |append to merged on id
        |  when matched then update name = new.name
        |  when missing then delete
        |
        |from merged
        |test _.rows should be [[4, 'D', 1]]""".stripMargin
    )
  }

  test("read a decimal default with separators between its digits") {
    val w = newWarehouse()
    run(
      w,
      """table prices = {
        |  id: int
        |  price: decimal[8,2] = 1_000.5
        |}
        |create table prices
        |append to prices (id) {
        |  from [[1]] as t(id)
        |}
        |from prices
        |select id, price = price::string
        |test _.rows should be [[1, '1000.50']]""".stripMargin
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
    openWarehouse(w).table("decl").uniqueKeys shouldBe Seq(Seq("id"))
    val dup = intercept[WvletLangException] {
      run(w, "append to decl (id, name) {\n  from [[1, 'x']] as t(id, name)\n}")
    }
    dup.getMessage shouldContain "unique"
    val nn = intercept[WvletLangException] {
      run(w, "append to decl (id, name) {\n  from [[5, null]] as t(id, name)\n}")
    }
    nn.getMessage shouldContain "NOT NULL"
    run(w, "drop table decl")
    openWarehouse(w).exists("decl") shouldBe false
  }

  test("check every declared key of a write against the rows that stay") {
    val w = newWarehouse()
    run(
      w,
      """table users = {
        |  note: string
        |  id: int primary key
        |  email: string unique
        |  score: double unique
        |}
        |create table users
        |append to users {
        |  from [
        |    ['a', 1, 'a@x', 1.5],
        |    ['b', 2, null, 'nan'::double]
        |  ] as t(note, id, email, score)
        |}
        |append to users {
        |  from [['c', 3, 'c@x', null]] as t(note, id, email, score)
        |}""".stripMargin
    )
    def write(head: String, row: String): Unit = run(
      w,
      s"from [${row}] as t(note, id, email, score)\n${head}"
    )
    def failure(head: String, row: String): String =
      intercept[WvletLangException](write(head, row)).getMessage

    failure("append to users", "['d', 1, 'd@x', 2.5]") shouldContain "(1)"
    failure("append to users", "['d', 4, 'a@x', 2.5]") shouldContain "(a@x)"
    failure("append to users", "['d', 4, 'd@x', 'nan'::double]") shouldContain "(NaN)"
    // The row with the same email is in a file that holds no row with the key of the write
    failure("append to users on id", "['c', 3, 'a@x', 2.5]") shouldContain "(a@x)"
    failure(
      "append to users on id\n  when matched then update email = new.email",
      "['c', 3, 'a@x', 2.5]"
    ) shouldContain "(a@x)"
    // NULLs never collide, and a row may keep its own key
    write("append to users", "['d', 4, null, null]")
    write("append to users on id", "['e', 1, 'a@x', 1.5]")
    run(
      w,
      """from users
        |order by id
        |select note
        |test _.rows should be [['e'], ['b'], ['c'], ['d']]""".stripMargin
    )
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
    val users = openWarehouse(w).table("users")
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
    // Another writer doesn't check the constraints, which are in a wvlet table property
    val wh    = openWarehouse(w)
    val pk    = wh.table("pk")
    val types = pk.schema.fields.map(_.ptype)
    wh.append(
      "pk",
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
    openWarehouse(w).exists("ren") shouldBe false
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

end WarehouseCases
