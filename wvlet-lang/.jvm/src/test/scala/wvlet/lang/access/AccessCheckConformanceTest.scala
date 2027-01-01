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
package wvlet.lang.access

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableColumn
import wvlet.lang.catalog.Catalog.TableDef
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * An admin under an access policy runs the access check and the catalog filtering, and must get
  * exactly the SQL compiled without a policy: the check never changes plans
  */
class AccessCheckConformanceTest extends UniTest:

  private def sqlOf(file: String, policy: Option[AccessControl]): String =
    // Compile each spec alone: spec/basic files compiled together can see each other's vals
    val compiler = Compiler(
      CompilerOptions(workEnv = WorkEnv("spec/basic"), dbType = DBType.DuckDB)
    )
    policy.foreach(compiler.setAccessControl(Principal.admin, _))
    val unit = CompilationUnit.fromFile(file)
    try
      val result = compiler.compileSingleUnit(unit)
      if result.hasFailures then
        s"error: ${result.failureException.getMessage}"
      else
        GenSQL
          .generateSQL(unit)(using result.context)
          .linesIterator
          .filterNot(_.startsWith("-- wvlet version="))
          .mkString("\n")
    catch
      case NonFatal(e) =>
        s"error: ${e.getMessage}"
      case e: StackOverflowError =>
        // Some flow specs overflow GenSQL without a policy too
        "error: stack overflow"

  test("should compile spec/basic for an admin under a policy as without one") {
    val files =
      Files
        .walk(Paths.get("spec/basic"))
        .iterator()
        .asScala
        .map(_.toString)
        .filter(_.endsWith(".wv"))
        .toSeq
        .sorted
    files.size shouldMatch {
      case n: Int if n > 100 =>
    }
    val policy = InMemoryAccessControl(AccessPolicy())
    val plain  = files.map(f => f -> sqlOf(f, None))
    // Specs whose SQL changes between runs (ulid_string), or that end in an error, compare nothing
    val (compared, skipped) = plain.partition((f, sql) =>
      !sql.startsWith("error:") && sql == sqlOf(f, None)
    )
    debug(skipped.map((f, sql) => s"${f}: ${sql.linesIterator.next()}").mkString("\n"))
    skipped.map((f, _) => f.stripPrefix("spec/basic/")) shouldBe
      List(
        "ddl/update-and-upsert.wv",
        "ddl/write-quoted-columns.wv",
        "flow-params.wv",
        "flow-run.wv",
        "read-wv.wv",
        "val.wv"
      )
    compared.filter((f, sql) => sql != sqlOf(f, Some(policy))).map(_._1) shouldBe Nil
  }

  // The in-process engine's catalog after `use database d2`. Each table has a column of its place
  private class SwitchedCatalog(name: String, current: Option[String], places: Seq[String])
      extends InMemoryCatalog(name, Nil, DBType.Wvlet):
    override def currentDatabase: Option[String]         = current
    override def database(name: String): Option[Catalog] =
      Option.when(name == "d2" || name == "d3")(SwitchedCatalog(name, None, Nil))

    override def findTable(name: TableName, defaultSchema: String): Option[TableDef] =
      val place =
        name.schema match
          case s if name.catalog.isDefined =>
            s"${name.catalog.get}_${s.getOrElse("main")}"
          case Some(db) if database(db).isDefined =>
            s"${db}_main"
          case s =>
            s"${current.getOrElse(catalogName)}_${s.getOrElse("main")}"
      Option.when(places.contains(place))(
        TableDef(name, Seq(TableColumn(s"${place}_id", DataType.LongType)))
      )

  private def switchedSQL(query: String, user: Principal, policy: Option[AccessControl]): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Wvlet))
    compiler.setDefaultCatalog(
      SwitchedCatalog(
        "wvlet",
        Some("d2"),
        Seq("wvlet_main", "wvlet_s", "d2_main", "d2_s", "d3_main")
      )
    )
    policy.foreach(compiler.setAccessControl(user, _))
    val unit   = CompilationUnit.fromWvletString(query)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    GenSQL.withoutHeader(GenSQL.generateSQL(unit)(using result.context))

  private val switchedQueries = Seq(
    "from ${t}",
    "from ${t} select ${p}_id",
    "from ${t} as a join ${t} as b on a.${p}_id = b.${p}_id",
    "from [[1]] as v(id) where id in (from ${t} select ${p}_id)",
    "model m = { from ${t} }\nfrom m",
    "from [[1]] as v(id) save to ${t}",
    "from [[1]] as v(id) append to ${t}",
    "from ${t} where ${p}_id = 1 delete",
    "truncate ${t}",
    "drop table ${t}",
    "rename table ${t} to ${u}"
  )

  // A name on database d2, what it stands for, and its column
  private val switchedNames = Seq(
    ("t", "d2.main.t", "d2.main.u", "d2_main"),
    ("main.t", "d2.main.t", "d2.main.u", "d2_main"),
    ("s.t", "d2.s.t", "d2.s.u", "d2_s"),
    ("d3.t", "d3.main.t", "d3.main.u", "d3_main")
  )

  private def bind(query: String, table: String, newName: String, place: String): String = query
    .replace("${t}", table)
    .replace("${u}", newName)
    .replace("${p}", place)

  test("should compile a user's names on another database as if the database was written") {
    val user   = Principal("carol", org = Some("acme"))
    val policy = InMemoryAccessControl(
      AccessPolicy(grants =
        Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")) +:
          Seq("d2", "d3").map(d =>
            Grant(Privilege.ownership, SecurableObject.catalog(d), Grantee.User("carol"))
          )
      )
    )
    val nothing = InMemoryAccessControl(AccessPolicy())
    for
      q                         <- switchedQueries
      (name, full, newName, at) <- switchedNames
    do
      val short = bind(q, name, name.replaceAll("t$", "u"), at)
      val sql   = switchedSQL(short, user, Some(policy))
      sql shouldBe switchedSQL(bind(q, full, newName, at), user, Some(policy))
      sql shouldContain full
      // An admin's names stay as they are, and a user without a grant is refused
      switchedSQL(short, Principal.admin, Some(policy)) shouldBe switchedSQL(short, user, None)
      Set(StatusCode.PERMISSION_DENIED, StatusCode.TABLE_NOT_FOUND).contains(
        intercept[WvletLangException](switchedSQL(short, user, Some(nothing))).statusCode
      ) shouldBe true
  }

end AccessCheckConformanceTest
