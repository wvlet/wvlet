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

import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.lstore.DatabaseStoreOptions
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.lstore.ObjectLogStorage
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.io.File
import scala.util.control.NonFatal

/**
  * TPC-H on worker processes that read the tables from a real S3 API. Runs only when
  * `WVLET_LSTORE_S3_TEST` names a prefix (`s3://bucket/prefix`) and `WVLET_LSTORE_S3_ENDPOINT` the
  * service, as `S3CompatibleStoreTest` does; the workers inherit the AWS environment. The test
  * deletes what it writes
  */
class S3CompatibleClusterTest extends UniTest with wvlet.uni.log.LogSupport:
  private val prefix   = sys.env.get("WVLET_LSTORE_S3_TEST")
  private val endpoint = sys.env.get("WVLET_LSTORE_S3_ENDPOINT")
  private val token    = "s3-cluster-token"
  private val logDir   = File("target/s3-cluster")

  private def withCluster[A](workers: Int)(f: HttpCluster => A): A =
    val options = ClusterOptions().withWorkers(workers).withSlots(2).withTasks(workers)
    val cluster = HttpCluster(WvletEngine(), options, "127.0.0.1", 0, token)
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

  test("should run TPC-H over an L-Store database on S3 on worker processes") {
    if prefix.isEmpty || endpoint.isEmpty then
      skip("Set WVLET_LSTORE_S3_TEST and WVLET_LSTORE_S3_ENDPOINT to run")
    val uri     = s"${prefix.get.stripSuffix("/")}/${ULID.newULIDString.toLowerCase}"
    val options = DatabaseStoreOptions
      .default
      .withEndpoint(endpoint.get)
      .withPathStyle(true)
      .withRegion(sys.env.getOrElse("AWS_REGION", "us-east-1"))
    try
      val w = LogTpchTables.fill(new LogWarehouse(uri, LogWarehouse.create(uri, options)))
      w.table("orders").descriptor match
        case Some(SourceDescriptor.LStore(files)) =>
          files.database.flatMap(_.access.s3.endpoint) shouldBe endpoint
        case other =>
          fail(s"Not described: ${other}")
      withCluster(3) { cluster =>
        val tpch = LogTpchTables.conformance(w, ClusterAccelerator(cluster))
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
    end try
  }

end S3CompatibleClusterTest
