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
package wvlet.lang.server

import wvlet.lang.access.*
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/**
  * The query sessions of a server with databases on an S3 API, for two orgs that share it. `Server`
  * can be closed and made again over the same files, as a restart does
  */
abstract class SharedDatabasesFixture extends UniTest:
  protected given QueryProgressMonitor = QueryProgressMonitor.noOp

  protected val s3: FakeS3Server = FakeS3Server()
  protected val folder: Path     = Files.createTempDirectory("wv-shared")
  private val policyBefore       = RemoteAccess.policy

  protected val root: Principal       = Principal.admin
  protected val eva: Principal        = Principal("eva", org = Some("acme"))
  protected val ann: Principal        = Principal("ann", org = Some("acme"))
  protected val gus: Principal        = Principal("gus", org = Some("globex"))
  protected val users: Seq[Principal] = Seq(eva, ann, gus)

  protected def grant(p: Privilege, on: SecurableObject, to: Principal): Grant = Grant(
    p,
    on,
    Grantee.User(to.user)
  )

  protected val engine: ConnectorConfig = ConnectorConfig(
    name = "wvlet",
    `type` = "wvlet",
    default = true,
    properties = Map(
      "s3Endpoint"  -> s3.url,
      "s3Region"    -> "us-east-1",
      "s3PathStyle" -> true,
      "s3Anonymous" -> true
    )
  )

  protected def connectors: Seq[ConnectorConfig] = Seq(engine)

  protected val file: Path = folder.resolve("databases.json")

  protected class Server(
      grants: Seq[Grant] = Nil,
      sharing: Boolean = true,
      retryMillis: Long = 200L,
      workFolder: String = folder.toString
  ) extends AutoCloseable:
    val access = InMemoryAccessControl(
      AccessPolicy(grants =
        Seq("acme", "globex").map(o =>
          Grant(Privilege.run_job, SecurableObject.org(o), Grantee.Org(o))
        ) ++ grants
      )
    )

    val workEnv   = WorkEnv(path = workFolder)
    val profile   = Profile(name = "server", connectors = connectors)
    val databases = Option.when(sharing)(ServerDatabases(file, S3Settings.of(engine), retryMillis))
    private val provider = ConnectorProvider(workEnv, sharedDatabases = databases)
    private val threads  = ThreadManager()
    val sessions         = ScriptRunnerSessions(
      workEnv,
      WvletScriptRunnerConfig(interactive = false, profile = profile, catalog = None, schema = None)
        .withAccessControl(access),
      provider,
      threads,
      TaskQueue(InMemoryItemStore()),
      ScriptRunnerSessions.DefaultIdleTimeout
    )

    def run(principal: Principal, query: String, session: String = "a"): Seq[String] =
      val r = sessions
        .runnerFor(Some(session), principal = principal)
        .runStatement(QueryRequest(query = query, querySelection = QuerySelection.All))
      r.getAllErrors.headOption.foreach(e => throw e)
      val last =
        r match
          case l: QueryResultList if l.list.nonEmpty =>
            l.list.last
          case other =>
            other
      last.toTSV.linesIterator.drop(1).filter(_.nonEmpty).toSeq

    def failure(principal: Principal, query: String): WvletLangException =
      intercept[WvletLangException](run(principal, query))

    def codeOf(principal: Principal, query: String): StatusCode =
      failure(principal, query).statusCode

    override def close(): Unit =
      sessions.close()
      threads.close()
      provider.close()
      databases.foreach(_.close())

  end Server

  protected def withServer[A](grants: Grant*)(body: Server => A): A =
    val s = Server(grants)
    try body(s)
    finally s.close()

  protected def awaited[A](what: String)(body: => Option[A]): A =
    val end    = System.currentTimeMillis() + 20000
    var result = body
    while result.isEmpty && System.currentTimeMillis() < end do
      Thread.sleep(20)
      result = body
    result.getOrElse(fail(s"Timed out: ${what}"))

  override def before: Unit =
    RemoteAccess.setProcessPolicy(
      RemoteAccessPolicy.allowPrefixes(
        Seq("s3://lake/ops/"),
        Map("eu" -> "s3://lake/eu/", "us" -> "s3://lake/us/")
      )
    )
    Files.deleteIfExists(file)

  override def afterAll: Unit =
    RemoteAccess.setProcessPolicy(policyBefore)
    s3.close()

end SharedDatabasesFixture
