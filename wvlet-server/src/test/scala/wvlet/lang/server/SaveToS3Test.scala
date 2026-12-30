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
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.vector.*
import wvlet.lang.runner.*
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.connector.SqlFileExport
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** `save to 's3://…'` where no location has a role */
class SaveToS3Test extends UniTest:
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val s3            = FakeS3Server()
  private val folder        = Files.createTempDirectory("wv-save-s3").toRealPath()
  private val workEnv       = WorkEnv(path = folder.toString)
  private val provider      = ConnectorProvider(workEnv)
  private val threadManager = ThreadManager()

  private def profileOf(engine: String): Profile = Profile(
    name = engine,
    connectors = Seq(
      ConnectorConfig(
        name = engine,
        `type` = engine,
        default = true,
        properties =
          if engine == "wvlet" then
            Map(
              "s3Endpoint"  -> s3.url,
              "s3Region"    -> "us-east-1",
              "s3PathStyle" -> true,
              "s3Anonymous" -> true
            )
          else
            Map.empty
      )
    )
  )

  private def run(query: String, engine: String = "wvlet"): Seq[String] =
    val profile = profileOf(engine)
    val runner  = WvletScriptRunner(
      workEnv,
      WvletScriptRunnerConfig(
        interactive = false,
        profile = profile,
        catalog = None,
        schema = None
      ),
      QueryExecutor(provider, profile, workEnv),
      threadManager
    )
    try
      val r = runner.runStatement(QueryRequest(query = query, querySelection = QuerySelection.All))
      r.getAllErrors.headOption.foreach(e => throw e)
      r.toTSV.linesIterator.drop(1).filter(_.nonEmpty).toSeq
    finally
      runner.close()

  private def withPolicy[A](p: RemoteAccessPolicy)(body: => A): A =
    val before = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(p)
    try body
    finally RemoteAccess.setProcessPolicy(before)

  private def stored(key: String): Option[String] =
    val uri = ObjectUri("lake", key)
    s3.store.head(uri).map(_ => String(s3.store.get(uri), "UTF-8"))

  override def afterAll: Unit =
    threadManager.close()
    provider.close()
    s3.close()

  test("should save and read files on S3 outside of a server") {
    withPolicy(RemoteAccessPolicy.Open) {
      for ext <- Seq("csv", "tsv", "json", "parquet") do
        run(s"from [[1, 'あ'], [2, 'b']] as t(id, v) save to 's3://lake/cli/x.${ext}'")
        run(s"from 's3://lake/cli/x.${ext}' order by id") shouldBe Seq("1\tあ", "2\tb")
      run("from [[1]] as t(id) save to 's3://lake/cli/d' with format: 'csv', delimiter: ';'")
      stored("cli/d") shouldBe Some("id\n1\n")
      intercept[WvletLangException](run("from [[1]] as t(id) save to 'gs://lake/x.csv'"))
        .getMessage shouldContain "only to s3://"
    }
  }

  test("should publish nothing when the rows stop with an error") {
    val settings = S3Settings(
      region = Some("us-east-1"),
      endpoint = Some(s3.url),
      pathStyle = true,
      anonymous = true
    )
    val schema                = Schema(IndexedSeq(Field("id", PType.Int64)))
    def rows: Iterator[Batch] = Iterator(Batch(Array(Vec.nullVec(PType.Int64, 3)), 3))
    withPolicy(RemoteAccessPolicy.Open) {
      for ext <- Seq("csv", "parquet") do
        val path = s"s3://lake/rows/x.${ext}"
        intercept[WvletLangException] {
          DataFileWriter.write(
            path,
            schema,
            rows ++
              Iterator
                .single(())
                .map(_ => throw StatusCode.QUERY_EXECUTION_FAILURE.newException("bad row")),
            s3 = Some(settings)
          )
        }.getMessage shouldContain "bad row"
        stored(s"rows/x.${ext}") shouldBe None
        DataFileWriter.write(path, schema, rows, s3 = Some(settings))
        stored(s"rows/x.${ext}").isDefined shouldBe true
    }
  }

  test("should write nothing remote for a caller that checked no rights") {
    val schema = Schema(IndexedSeq(Field("id", PType.Int64)))
    // Such as activate('file') of a stage on Trino
    for p <- Seq(RemoteAccessPolicy.Open, RemoteAccessPolicy.allowPrefixes(Seq("s3://lake/a/"))) do
      withPolicy(p) {
        intercept[WvletLangException](
          SqlFileExport.writeBatches("s3://lake/a/x.csv", schema, Iterator.empty, Map.empty)
        ).getMessage shouldContain "Cannot write"
      }
  }

  test("should not take a published file for a failed save when the answer is lost") {
    withPolicy(RemoteAccessPolicy.Open) {
      val q =
        "from range(12000) as r(i) | select i, repeat('x', 1000) as x " +
          "save to 's3://lake/lost/x.csv'"
      s3.losesNextCompletion = true
      run(q)
      s3.losesNextCompletion shouldBe false
      run("from 's3://lake/lost/x.csv' | select count(*)") shouldBe Seq("12000")
    }
  }

  test("should say that a write failed, not a read") {
    withPolicy(RemoteAccessPolicy.Open) {
      s3.failsFromPart = 1
      try
        intercept[WvletLangException](
          run(
            "from range(12000) as r(i) | select repeat('x', 1000) as x save to 's3://lake/f/x.csv'"
          )
        ).getMessage shouldContain "Failed to write s3://lake/f/x.csv"
      finally s3.failsFromPart = Int.MaxValue
    }
  }

  test("should write nothing remote on a server without an access policy") {
    val p = RemoteAccessPolicy.allowPrefixes(Seq("s3://lake/a/"), Map("eu" -> "s3://lake/eu/"))
    withPolicy(p) {
      for
        folder <- Seq("a", "eu", "other")
        engine <- Seq("wvlet", "duckdb")
      do
        intercept[WvletLangException](
          run(s"from [[1]] as t(id) save to 's3://lake/${folder}/x.csv'", engine)
        ).statusCode shouldBe StatusCode.PERMISSION_DENIED
        stored(s"${folder}/x.csv") shouldBe None
    }
  }

end SaveToS3Test
