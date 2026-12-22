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

end S3CompatibleClusterTest
