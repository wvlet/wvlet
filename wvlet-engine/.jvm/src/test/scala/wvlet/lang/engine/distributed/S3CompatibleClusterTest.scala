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
package wvlet.lang.engine.distributed

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.hosted.FakeIcebergRest
import wvlet.lang.engine.catalog.hosted.HostedCatalog
import wvlet.lang.engine.vector.*
import wvlet.lang.engine.EngineConformance
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.lstore.DatabaseStoreOptions
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.lstore.ObjectLogStorage
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.S3Config
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.io.File
import scala.util.control.NonFatal

/**
  * TPC-H on worker processes that read L-Store tables, Parquet files, and Iceberg tables from a
  * real S3 API. Runs only when `WVLET_LSTORE_S3_TEST` names a prefix (`s3://bucket/prefix`) and
  * `WVLET_LSTORE_S3_ENDPOINT` the service, as `S3CompatibleStoreTest` does; the workers inherit the
  * AWS environment. The test deletes what it writes
  */
class S3CompatibleClusterTest extends UniTest with wvlet.uni.log.LogSupport:
  private val prefix   = sys.env.get("WVLET_LSTORE_S3_TEST")
  private val endpoint = sys.env.get("WVLET_LSTORE_S3_ENDPOINT")
  private val token    = "s3-cluster-token"
  private val logDir   = File("target/s3-cluster")

  private def withCluster[A](workers: Int)(f: HttpCluster => A): A =
    val options = ClusterOptions().withWorkers(workers).withSlots(2).withTasks(workers)
    val cluster = HttpCluster(WvletEngine(), options, "127.0.0.1", 0, ClusterToken(token))
    try
      val launcher = WorkerLauncher.LocalProcess(jvmOptions = Seq("-Xmx1g"))
      val configs  = (0 until workers).map { i =>
        launcher ->
          ClusterWorkerConfig(s"http://127.0.0.1:${cluster.boundPort}")
            .withId(s"s3-${cluster.boundPort}-${i}")
            .withHost("127.0.0.1")
            .withAdvertisedHost("127.0.0.1")
            .withSlots(options.taskSlots)
      }
      val started = WorkerLauncher.startAll(cluster, configs, token, logDir)
      try f(cluster)
      finally started.foreach(_.stop())
    finally
      cluster.close()

  // A new prefix, deleted at the end
  private def withPrefix[A](f: (String, DatabaseStoreOptions) => A): A =
    if prefix.isEmpty || endpoint.isEmpty then
      skip("Set WVLET_LSTORE_S3_TEST and WVLET_LSTORE_S3_ENDPOINT to run")
    val uri     = s"${prefix.get.stripSuffix("/")}/${ULID.newULIDString.toLowerCase}"
    val options = DatabaseStoreOptions
      .default
      .withEndpoint(endpoint.get)
      .withPathStyle(true)
      .withRegion(sys.env.getOrElse("AWS_REGION", "us-east-1"))
    try f(uri, options)
    finally
      LogDatabases.storage(uri, options) match
        case s: ObjectLogStorage =>
          try
            s.deleteAll(s.list("", limit = Int.MaxValue))
          catch
            case NonFatal(e) =>
              warn(s"Couldn't delete ${uri}: ${e.getMessage}")
        case _ =>
          ()

  // TPC-H on 3 worker processes returns DuckDB's rows, with nothing kept in this process
  private def runTpch(open: ClusterAccelerator => EngineConformance): Unit =
    withCluster(3) { cluster =>
      val tpch = open(ClusterAccelerator(cluster))
      try
        val mismatches =
          for
            unit <- tpch.units
            r    <- tpch.run(unit)
            if !r.matched
          yield s"${r.name}: ${r.message}"
        mismatches shouldBe Nil
      finally
        tpch.close()
      cluster.stats.processBound.get() shouldBe 0L
      cluster.stats.tasks.get() > cluster.stats.queries.get() shouldBe true
    }

  test("should run TPC-H over an L-Store database on S3 on worker processes") {
    withPrefix { (uri, options) =>
      val w = LogTpchTables.fill(new LogWarehouse(uri, LogWarehouse.create(uri, options)))
      w.table("orders").descriptor match
        case Some(SourceDescriptor.LStore(files)) =>
          files.database.flatMap(_.access.s3.endpoint) shouldBe endpoint
        case other =>
          fail(s"Not described: ${other}")
      runTpch(LogTpchTables.conformance(w, _))
    }
  }

  // `files` on S3, by their names under the root that `f` gets
  private def withFiles[A](files: Seq[(String, Array[Byte])])(f: (String, S3Settings) => A): A =
    withPrefix { (uri, _) =>
      val s3 = S3Settings
        .default
        .withEndpoint(endpoint.get)
        .withPathStyle(true)
        .withRegion(sys.env.getOrElse("AWS_REGION", "us-east-1"))
      val store = ObjectStore.s3(
        S3Config.default.withEndpoint(endpoint.get).withPathStyle(true).withRegion(s3.region.get)
      )
      // Outside the prefix that `withPrefix` attaches as a database
      val root = s"${uri}-files"
      try
        files.foreach((n, bytes) => store.put(ObjectUri.parse(s"${root}/${n}"), bytes))
        f(root, s3)
      finally
        files.foreach((n, _) => store.delete(ObjectUri.parse(s"${root}/${n}")))
    }

  test("should run TPC-H over Parquet files on S3 on worker processes") {
    withFiles(RemoteTpchFiles.files())((root, s3) =>
      runTpch(RemoteTpchFiles.conformance(root, s3, _))
    )
  }

  test("should run TPC-H over Iceberg tables with delete files on S3 on worker processes") {
    withFiles(IcebergTpchTables.files(IcebergTpchTables.write()))((root, s3) =>
      runTpch(IcebergTpchTables.conformance(root, s3, _))
    )
  }

  test("should write a table of an Iceberg REST catalog on S3 from worker processes") {
    withPrefix { (uri, _) =>
      val region = sys.env.getOrElse("AWS_REGION", "us-east-1")
      val store  = ObjectStore.s3(
        S3Config.default.withEndpoint(endpoint.get).withPathStyle(true).withRegion(region)
      )
      val root = s"${uri}-lake"
      val fake = FakeIcebergRest()
      fake.vend = false
      fake.warehouse = root
      fake.putFile = (file, bytes) => store.put(ObjectUri.parse(file), bytes)
      val lake = HostedCatalog.of(
        ConnectorConfig(
          name = "lake",
          `type` = "iceberg_rest",
          properties = Map(
            "uri"                -> fake.uri,
            "storageCredentials" -> "aws",
            "s3Region"           -> region,
            "s3Endpoint"         -> endpoint.get,
            "s3PathStyle"        -> true
          )
        )
      )
      val source = java.nio.file.Files.createTempDirectory("wvlet-s3-rest").toRealPath()
      (0 until 4).foreach { i =>
        val ids = Vec.fromValues(PType.Int64, (i * 1000L until (i + 1) * 1000L))
        WriteSink
          .of(source.toString, Schema(IndexedSeq(Field("id", PType.Int64))), None)
          .writeFile(s"${source}/${i}.parquet", Iterator(Batch(Array(ids), 1000)))
      }
      try
        withCluster(2) { cluster =>
          val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
          val engine   = WvletEngine(accelerator = Some(ClusterAccelerator(cluster)))
          def write(query: String, append: Boolean): Unit =
            val unit   = CompilationUnit.fromWvletString(query)
            val result = compiler.compileSingleUnit(unit)
            TableWriter(WvletEngine()).writeToTarget(
              "lake.sales.t",
              EngineTPCHBench.queryOf(unit).get,
              Option.when(append)(lake.columns("sales", "t").get),
              Nil,
              engine
            )((id, reads) =>
              lake.writer.fileTarget("sales", "t", id, append, ifNotExists = false, reads)
            )(using result.context)
          write(s"from '${source}' where id < 2500 select id", append = false)
          write(s"from '${source}' where id >= 2500 select id", append = true)
          cluster.stats.resultRows.get() shouldBe 0L
        }
        val ids =
          lake
            .find("sales", "t", "t")
            .get
            .scan(ScanSpec())
            .flatMap(b => (0 until b.size).map(b.column(0).get(_).toString.toLong))
            .toSeq
        ids.sorted shouldBe (0L until 4000L)
        store
          .list(ObjectUri.parse(s"${root}/"), recursive = true)
          .exists(_.uri.key.endsWith(".writing")) shouldBe false
      finally
        lake.close()
        fake.close()
        FileSystem.deleteRecursively(IOPath.parse(source.toString))
        store
          .list(ObjectUri.parse(s"${root}/"), recursive = true)
          .toSeq
          .foreach(o => store.delete(o.uri))
      end try
    }
  }

end S3CompatibleClusterTest
