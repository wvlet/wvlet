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
package wvlet.lang.runner.access

import wvlet.lang.access.*
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.*
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files

import scala.util.control.NonFatal

/**
  * A user who may create tables, but not change `secret`, can't reach it by another spelling of its
  * name
  */
abstract class TableNameAccessCases(storage: Option[String]) extends UniTest:
  private val workEnv = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val profile = WvletEngineProfiles.of(
    storage.map(_ -> Files.createTempDirectory("wv-names").toString).toMap
  )

  private val engine   = profile.defaultEngine
  private val provider = ConnectorProvider(workEnv)
  private val executor = QueryExecutor(provider, profile, workEnv)
  private val compiler =
    val c = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType)
    )
    c.setDefaultCatalog(
      ConnectorCatalogs.catalogOf(
        executor.getConnector(engine),
        engine,
        WvletEngineSession.defaultCatalogName(engine).getOrElse("memory"),
        "main"
      )
    )
    c

  private val catalog = compiler.getDefaultCatalog.catalogName
  private val carol   = Principal("carol", groups = Set("staff"), org = Some("acme"))
  // May create in every schema, also ones that don't exist
  private val dave   = Principal("dave", groups = Set("staff"), org = Some("acme"))
  private val main   = SecurableObject.schema(catalog, "main")
  private val access = InMemoryAccessControl(
    AccessPolicy(grants =
      Seq(
        Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")),
        Grant(Privilege.usage, SecurableObject.catalog(catalog), Grantee.Group("staff")),
        Grant(Privilege.usage, main, Grantee.Group("staff")),
        Grant(Privilege.create, main, Grantee.User("carol")),
        Grant(Privilege.create, SecurableObject.catalog(catalog), Grantee.User("dave")),
        Grant(
          Privilege.ownership,
          SecurableObject.table(catalog, "main", "mine"),
          Grantee.Group("staff")
        )
      )
    )
  )

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def run(principal: Principal, text: String): Seq[Seq[Any]] =
    compiler.setAccessControl(principal, access)
    val unit   = CompilationUnit.fromWvletString(text)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    def flatten(q: QueryResult): Seq[QueryResult] =
      q match
        case l: QueryResultList =>
          l.list.flatMap(flatten)
        case p: PlanResult =>
          flatten(p.result)
        case other =>
          Seq(other)
    val all = flatten(executor.executeSingle(unit, result.context))
    all.flatMap(_.getError).headOption.foreach(throw _)
    all
      .collect { case t: TableRows =>
        t.rows.map(_.values.toSeq)
      }
      .lastOption
      .getOrElse(Nil)

  private val aliases = Seq(
    "`secret/`",
    "`/secret`",
    "`./secret`",
    "`x/../secret`",
    "`../main/secret`",
    "`secret.`",
    "`secret..`",
    "main.`secret/`",
    "main.`secret.`",
    "`main/secret`",
    "`.`",
    "``",
    "`ſecret`",
    "`secret\u0000`",
    "`..`.main.secret",
    "`main/`.secret",
    "`maın`.secret"
  )

  // The columns of the table, declared in the schema that the name gives
  private def declared(name: String): String =
    val parts   = "`[^`]*`|[^.`]+".r.findAllIn(name).toList
    val binding =
      parts.init match
        case Nil =>
          ""
        case List(schema) =>
          s" in ${catalog}.${schema}"
        case qualifier =>
          s" in ${qualifier.mkString(".")}"
    s"table ${parts.last}${binding} = { id: int }\n"

  // A create that finds no declaration never reaches the engine
  private def isUndeclared(message: String): Boolean = message.contains(
    "No table declaration found"
  )

  private def makeTables(): Unit =
    run(Principal.admin, "from [[1]] as t(id) save to secret")
    run(Principal.admin, "from [[1]] as t(id) save to mine")

  private val statements = Seq[(String, String => String)](
    "save"                 -> (n => s"from [[9]] as t(id) save to ${n}"),
    "append"               -> (n => s"from [[9]] as t(id) append to ${n}"),
    "create"               -> (n => s"${declared(n)}create table ${n}"),
    "create if not exists" -> (n => s"${declared(n)}create table ${n} if not exists"),
    "create with replace"  -> (n => s"${declared(n)}create or replace table ${n}"),
    "rename"               -> (n => s"rename table mine to ${n}"),
    "drop"                 -> (n => s"drop table ${n}"),
    "drop if exists"       -> (n => s"drop table ${n} if exists"),
    "truncate"             -> (n => s"truncate ${n}"),
    "delete"               -> (n => s"from ${n} delete"),
    "read"                 -> (n => s"from ${n}")
  )

  for (what, statement) <- statements do
    test(s"should not reach another table with ${what}") {
      // The statement works with a plain name, so that the refusals below mean something
      for plain <- Seq("fresh", "main.fresh") do
        makeTables()
        run(Principal.admin, "drop table fresh if exists")
        if !what.startsWith("create") && what != "rename" then
          run(Principal.admin, "from [[1]] as t(id) save to fresh")
        run(Principal.admin, statement(plain))
      makeTables()

      var undeclared = Set.empty[String]
      val reached    =
        for
          who  <- Seq(carol, dave)
          name <- aliases
          result =
            try
              s"ran: ${run(who, statement(name))}"
            catch
              case NonFatal(e) =>
                s"failed: ${e.getMessage}"
          rows =
            try
              run(Principal.admin, "from secret")
            catch
              case NonFatal(e) =>
                Seq(Seq(e.getMessage))
          _ = debug(s"${who} ${statement(name)} => ${result}")
          _ =
            if isUndeclared(result) then
              undeclared += name
          _ =
            // The next statement starts without what this one made
            try
              run(Principal.admin, s"drop table ${name} if exists")
            catch
              case NonFatal(e) =>
                debug(e.getMessage)
            makeTables()
          if rows != Seq(Seq(1)) || result.contains("Seq(1)") || result.contains("List(1)")
        yield s"${who} ${statement(name)} => ${result}, secret: ${rows}"
      reached shouldBe Nil
      // Only the name of a table with a dot can't be declared
      undeclared.filterNot(_.matches(".*`[^`]*\\.[^`]*`")) shouldBe Set.empty
    }

  end for

  test("should not reach a table of another schema by a spelling of the schema's name") {
    run(Principal.admin, "create schema sales")
    run(Principal.admin, "from [[1]] as t(id) save to sales.secret")
    // `ſ` is an `s` on a file system that folds case fully
    for name <- Seq("`ſales`.secret", "`sales/`.secret", "`x/../sales`.secret") do
      for (_, statement) <- statements do
        makeTables()
        try
          run(dave, statement(name))
        catch
          case NonFatal(e) =>
            (statement(name), isUndeclared(e.getMessage)) shouldBe (statement(name), false)
        (statement(name), run(Principal.admin, "from sales.secret")) shouldBe
          (statement(name), Seq(Seq(1)))
  }

end TableNameAccessCases

class WarehouseNameAccessTest     extends TableNameAccessCases(Some("warehouse"))
class LStoreNameAccessTest        extends TableNameAccessCases(Some("lstore"))
class LStoreSchemasNameAccessTest extends TableNameAccessCases(Some("lstoreSchemas"))
class MemoryNameAccessTest        extends TableNameAccessCases(None)
