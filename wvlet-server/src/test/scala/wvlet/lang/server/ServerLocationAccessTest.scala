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
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.InMemoryItemStore
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.test.UniTest
import wvlet.uni.weaver.Weaver

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*

/** Two users of one server, each with files of their own in one bucket of an S3 API */
class ServerLocationAccessTest extends UniTest:
  import ServerLocationAccessTest.*

  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val s3            = FakeS3Server()
  private val folder        = Files.createTempDirectory("wv-locations")
  private val workEnv       = WorkEnv(path = folder.toString)
  private val provider      = ConnectorProvider(workEnv)
  private val threadManager = ThreadManager()
  private val policyBefore  = RemoteAccess.policy
  private val eva           = Principal("eva", org = Some("acme"))
  private val uma           = Principal("uma", groups = Set("us-team"), org = Some("acme"))
  private val access        = InMemoryAccessControl(
    AccessPolicy(grants =
      Seq(Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")))
    )
  )

  private val sessions = ScriptRunnerSessions(
    workEnv,
    WvletScriptRunnerConfig(
      interactive = false,
      profile = Profile(
        name = "server",
        connectors = Seq(
          ConnectorConfig(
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
        )
      ),
      catalog = None,
      schema = None
    ).withAccessControl(access),
    provider,
    threadManager,
    TaskQueue(InMemoryItemStore()),
    ScriptRunnerSessions.DefaultIdleTimeout
  )

  private def run(principal: Principal, query: String): Seq[String] =
    val r = sessions
      .runnerFor(Some(principal.user), principal = principal)
      .runStatement(QueryRequest(query = query, querySelection = QuerySelection.All))
    r.getAllErrors.headOption.foreach(e => throw e)
    val last =
      r match
        case l: QueryResultList =>
          l.list.last
        case other =>
          other
    last.toTSV.linesIterator.drop(1).filter(_.nonEmpty).toSeq

  private def codeOf(principal: Principal, query: String): Option[StatusCode] =
    try
      run(principal, query)
      None
    catch
      case e: WvletLangException =>
        Some(e.statusCode)

  private def put(key: String, bytes: Array[Byte]): Unit = s3
    .store
    .put(ObjectUri("lake", key), bytes)

  private def filesOf(root: Path): Seq[(String, Array[Byte])] =
    Files
      .walk(root)
      .iterator()
      .asScala
      .filter(Files.isRegularFile(_))
      .map(f => root.relativize(f).toString -> Files.readAllBytes(f))
      .toSeq

  /** An Iceberg table with one row, as the files of its folder */
  private def icebergTable(v: String): Seq[(String, Array[Byte])] =
    val root = Files.createTempDirectory(folder, "table")
    Parquet.writeDataset(
      root.toString,
      Seq(LocationRow(v)),
      ParquetDatasetWriteOptions.default.withTableFormat(ParquetTableFormat.Iceberg)
    )
    filesOf(root).filterNot(_._1.endsWith("version-hint.text")) :+
      ("metadata/version-hint.text" -> "1".getBytes("UTF-8"))

  override def beforeAll: Unit =
    RemoteAccess.setProcessPolicy(
      RemoteAccessPolicy.allowPrefixes(
        Seq("s3://lake/free/"),
        Map("eu" -> "s3://lake/eu/", "us" -> "s3://lake/us/")
      )
    )
    val tables = Seq("eu", "us").map(t => t -> icebergTable(s"${t} row")).toMap
    for team <- Seq("eu", "us") do
      val file = folder.resolve(s"${team}.parquet")
      run(Principal.admin, s"from [['${team} row']] as t(v) save to '${file}'")
      put(s"${team}/x.parquet", Files.readAllBytes(file))
      put(s"${team}/x.csv", s"v\n${team} row\n".getBytes("UTF-8"))
      tables(team).foreach((name, bytes) => put(s"${team}/t/${name}", bytes))
    // Tables whose list of files is in location us
    val stolen = tables("us").map { (name, bytes) =>
      if name.endsWith(".metadata.json") then
        val text = String(bytes, "UTF-8")
        name ->
          "(\"manifest-list\"\\s*:\\s*\")[^\"]*/(metadata/[^\"]+\")"
            .r
            .replaceAllIn(text, "$1s3://lake/us/t/$2")
            .getBytes("UTF-8")
      else
        name -> bytes
    }
    for place <- Seq("eu/stolen", "free/stolen") do
      stolen
        // The list itself
        .filterNot(_._1.startsWith("metadata/snap-"))
        .foreach((name, bytes) => put(s"${place}/${name}", bytes))

  end beforeAll

  override def afterAll: Unit =
    RemoteAccess.setProcessPolicy(policyBefore)
    sessions.close()
    threadManager.close()
    provider.close()
    s3.close()

  private def readsOf(team: String): Seq[String] = Seq(
    s"from 's3://lake/${team}/x.parquet'",
    s"from 's3://lake/${team}/x.csv'",
    s"from 's3://lake/${team}/*.parquet'",
    s"from 's3://lake/${team}/t'",
    s"from 's3://lake/${team}/t/metadata/v1.metadata.json'",
    s"with q as { from 's3://lake/${team}/x.parquet' }\nfrom q",
    s"model m = { from 's3://lake/${team}/x.parquet' }\nfrom m",
    s"for i in [1] {\n  from 's3://lake/${team}/x.parquet'\n}",
    s"from 's3://lake/${team}/x.parquet' save to copied_${team}\nfrom copied_${team}"
  )

  test("should open the files of a location only to users with a grant on it") {
    val denied = Some(StatusCode.PERMISSION_DENIED)
    for
      user <- Seq(eva, uma)
      team <- Seq("eu", "us", "free")
      q    <- readsOf(team).take(5)
    do
      codeOf(user, q) shouldBe denied
    // By statements, to a user and to a group of the identity provider
    run(Principal.admin, "grant read on location eu to user eva")
    run(Principal.admin, "grant read on location us to group 'us-team'")
    // To save the copies
    for team <- Seq("eva", "uma") do
      access.grant(Grant(Privilege.ownership, SecurableObject.catalog("wvlet"), Grantee.User(team)))
    for (user, own, other) <- Seq((eva, "eu", "us"), (uma, "us", "eu")) do
      readsOf(other).foreach(q => codeOf(user, q) shouldBe denied)
      readsOf("free").foreach(q => codeOf(user, q) shouldBe denied)
      readsOf(own).foreach(q => run(user, q) shouldBe Seq(s"${own} row"))
      // One statement that reads both
      codeOf(
        user,
        s"from 's3://lake/${own}/x.parquet' concat { from 's3://lake/${other}/x.parquet' }"
      ) shouldBe denied
      codeOf(user, "from 's3://lake/*/x.parquet'") shouldBe denied
      codeOf(user, s"from 's3://lake/${own}/x.parquet' save to 's3://lake/${own}/y.parquet'")
        .shouldBe(denied)
  }

  test("should read no file of another location through a table's metadata") {
    // The control: the same table where nothing confines it
    run(Principal.admin, "from 's3://lake/free/stolen'") shouldBe Seq("us row")
    access.grant(Grant(Privilege.read, SecurableObject.location("eu"), Grantee.User("eva")))
    for table <- Seq("eu/stolen", "eu/stolen/metadata/v1.metadata.json") do
      codeOf(eva, s"from 's3://lake/${table}'") shouldBe Some(StatusCode.PERMISSION_DENIED)
  }

end ServerLocationAccessTest

object ServerLocationAccessTest:
  case class LocationRow(v: String) derives Weaver
