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
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** Queries over an `oltp` connector whose tables are mirrored into the engine's L-Store database */
class OltpMirrorQueryTest extends UniTest:
  private val dir     = Files.createTempDirectory("oltp-mirror-query")
  private val lake    = dir.resolve("lake").toString
  private val workEnv = WorkEnv(path = ".", logLevel = LogLevel.WARN)

  private val engine = ConnectorConfig(
    name = "wvlet",
    `type` = "wvlet",
    default = true,
    properties = Map("lstore" -> lake)
  )

  private val app = ConnectorConfig(
    name = "app",
    `type` = "oltp",
    properties = Map(
      "ddl"    -> "create table stock (w_id int, item text, qty int, primary key (w_id, item));",
      "path"   -> dir.resolve("app").toString,
      "mirror" -> lake,
      "mirrorInterval" -> "20ms"
    )
  )

  private class Site extends AutoCloseable:
    private val profile  = Profile(name = "dev", connectors = Seq(engine, app))
    private val provider = ConnectorProvider(workEnv)
    private val executor = QueryExecutor(provider, profile, workEnv)
    private val compiler = Compiler(
      CompilerOptions(sourceFolders = List("."), workEnv = workEnv, catalog = Some("wvlet"))
    )

    compiler.addConnectorCatalog(
      app.name,
      LazyCatalog(
        app.name,
        app.dbType,
        () => ConnectorCatalogs.catalogOf(provider.getConnector(app), app, app.name, "main")
      ),
      "main"
    )

    compiler.setDefaultCatalog(
      ConnectorCatalogs.catalogOf(provider.getConnector(engine), engine, "wvlet", "main")
    )

    compiler.setDefaultSchema("main")

    def run(statement: String): Seq[String] =
      val unit   = CompilationUnit.fromWvletString(statement)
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
      val all = flatten(executor.executeSingle(unit, result.context.withDebugRun(true)))
      all.flatMap(_.getError).headOption.foreach(throw _)
      all.lastOption.map(_.toTSV.linesIterator.drop(1).filter(_.nonEmpty).toList).getOrElse(Nil)

    def awaitMirror(): Unit =
      val deadline = System.currentTimeMillis() + 60000
      var last     = ""
      while !last.contains("\"behind\":0") do
        if System.currentTimeMillis() > deadline then
          fail(s"The mirror didn't catch up: ${last}")
        Thread.sleep(5)
        last = run("call app.mirror_status() select content").mkString

    override def close(): Unit =
      executor.close()
      provider.close()

  end Site

  private def using[A](body: Site => A): A =
    val s = Site()
    try body(s)
    finally s.close()

  test("should show a profile's OLTP tables in its L-Store database, and tell the mirror's state") {
    using { s =>
      s.run(
        "append to app.stock on w_id, item { from [[1, 'pen', 5], [1, 'ink', 7], [2, 'pen', 9]] as t(w_id, item, qty) }"
      )
      s.run("from app.stock where w_id = 1 and item = 'ink' update qty = 6")
      s.awaitMirror()
      s.run("from stock select w_id, item, qty order by w_id, item") shouldBe
        Seq("1\tink\t6", "1\tpen\t5", "2\tpen\t9")
    }
    using { s =>
      s.run("from app.stock where w_id = 2 delete")
      s.awaitMirror()
      s.run("from stock select w_id, item, qty order by w_id, item") shouldBe
        s.run("from app.stock select w_id, item, qty order by w_id, item")
      s.run("call app.rebuild_mirror() select status") shouldBe Seq("ok")
      s.run("from stock select count(*) as n") shouldBe Seq("2")
    }
  }

end OltpMirrorQueryTest
