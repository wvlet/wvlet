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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.RangeServer
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/** Remote Parquet files read by cluster workers, at the versions a query planned with */
class ClusterRemoteFilesTest extends UniTest:
  private val server = RangeServer()
  private val s3     = S3Settings
    .default
    .withEndpoint(server.url)
    .withRegion("us-east-1")
    .withPathStyle(true)
    .withAnonymous(true)

  private val nation   = Files.readAllBytes(Path.of("spec/tpch/data/nation.parquet"))
  private val region   = Files.readAllBytes(Path.of("spec/tpch/data/region.parquet"))
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  override def afterAll: Unit = server.close()

  private def fresh(): Unit =
    server.reset()
    server.objects.clear()
    RemoteFiles.clear()
    server.put("/bucket/g/a.parquet", nation, Some("\"a1\""))
    server.put("/bucket/g/b.parquet", nation, Some("\"b1\""))
    server.put("/bucket/nation.parquet", nation, Some("\"n1\""))
    server.put("/w/nation.parquet", nation, Some("\"w1\""))
    server.put("/w/plain.parquet", nation, None)

  // Plans a scan of `path` on a cluster, and passes what gives its number of rows
  private def withPlan[A](path: String, o: OptimizerOptions = OptimizerOptions())(
      f: (ClusterPlan, () => Int) => A
  ): A =
    val e       = WvletEngine(optimizer = o, s3 = s3)
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withTasks(2))
    try
      val unit = CompilationUnit.fromWvletString(s"from '${path}' select n_nationkey, n_name")
      val r    = compiler.compileSingleUnit(unit)
      if r.hasFailures then
        fail(r.failureReport.values.mkString("\n"))
      given Context = r.context
      val p    = e.runtimePlan(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context]))
      val plan = cluster.prepare(p)
      f(plan, () => cluster.execute(plan, ClusterCancel()).map(_.size).sum)
    finally
      cluster.close()

  private val glob = "s3://bucket/g/*.parquet"
  private val file = "s3://bucket/nation.parquet"
  private def web  = s"${server.url}/w/nation.parquet"

  test("should read files on S3 and https on workers, at the versions the plan names") {
    fresh()
    Seq(glob -> 50, file -> 25, web -> 25).foreach { (path, rows) =>
      withPlan(path) { (plan, run) =>
        plan.processBound shouldBe Map.empty
        server.requests.clear()
        run() shouldBe rows
        // The descriptor holds the files and their versions: workers neither list nor probe
        server.count("HEAD") shouldBe 0
        import scala.jdk.CollectionConverters.*
        server.requests.asScala.forall(_.headers.contains("range")) shouldBe true
      }
    }
  }

  test("should describe the versions of a query's own source only") {
    fresh()
    val source = ParquetSource("t", glob, s3 = s3)
    source.descriptor shouldBe None
    source.forQuery(cacheFooters = true).descriptor match
      case Some(d: SourceDescriptor.RemoteParquet) =>
        d.listings.flatMap(_.entries).flatMap(_._2).flatMap(_.etag) shouldBe Seq("\"a1\"", "\"b1\"")
        SourceDescriptor.open(d).descriptor shouldBe Some(d)
      case other =>
        fail(s"Not a remote descriptor: ${other}")
    source.forQuery(cacheFooters = true, fileScans = false).descriptor shouldBe None
  }

  test("should fail a query whose file was replaced after planning, also by one of the same size") {
    Seq(glob -> "/bucket/g/b.parquet", file -> "/bucket/nation.parquet", web -> "/w/nation.parquet")
      .foreach { (path, name) =>
        Seq(nation, region).foreach { bytes =>
          fresh()
          withPlan(path) { (plan, run) =>
            server.put(name, bytes, Some("\"replaced\""))
            RemoteFiles.clear()
            intercept[WvletLangException](run()).getMessage shouldContain "changed"
          }
        }
      }
  }

  test("should follow a redirect on a worker only where the server may") {
    fresh()
    server.put("/other/nation.parquet", nation, Some("\"w1\""))
    def descriptor = ParquetSource("t", web).forQuery(cacheFooters = true).descriptor
    RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq(s"${server.url}/w/")))
    val d =
      try descriptor
      finally RemoteAccess.setProcessPolicy(RemoteAccessPolicy.Open)
    // This process, as a worker's, allows every path
    server.redirects.put("/w/nation.parquet", s"${server.url}/other/nation.parquet")
    RemoteFiles.clear()
    def rows(d: Option[SourceDescriptor]) =
      SourceDescriptor.open(d.get).scan(ScanSpec()).map(_.size).sum
    val e = intercept[WvletLangException](rows(d))
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    RemoteFiles.clear()
    rows(descriptor) shouldBe 25
  }

  test("should not read a file added to a glob after planning") {
    fresh()
    withPlan(glob) { (plan, run) =>
      server.put("/bucket/g/c.parquet", nation, Some("\"c1\""))
      run() shouldBe 50
    }
  }

  test("should keep a file without a version on the server") {
    fresh()
    withPlan(s"${server.url}/w/plain.parquet") { (plan, run) =>
      plan.processBound.values.mkString shouldContain "ParquetSource"
      run() shouldBe 25
    }
  }

  test("should keep remote files on the server without distributed_remote_files") {
    fresh()
    withPlan(glob, OptimizerOptions().withDisabled(Optimization.DistributedRemoteFiles)) {
      (plan, run) =>
        plan.processBound.values.mkString shouldContain "ParquetSource"
        run() shouldBe 50
    }
  }

  test("should return DuckDB's rows for TPC-H over files on S3") {
    fresh()
    RemoteTpchFiles
      .files()
      .foreach((n, bytes) => server.put(s"/bucket/tpch/${n}", bytes, Some(s"\"${n.hashCode}\"")))
    val cluster = LocalCluster(
      WvletEngine(),
      ClusterOptions().withWorkers(3).withTasks(3).withBroadcastRows(0).withBroadcastBytes(0)
    )
    val tpch = RemoteTpchFiles.conformance("s3://bucket/tpch", s3, ClusterAccelerator(cluster))
    try
      val mismatches =
        for
          unit <- tpch.units
          r    <- tpch.run(unit)
          if !r.matched
        yield s"${r.name}: ${r.message}"
      mismatches shouldBe Nil
      cluster.stats.processBound.get() shouldBe 0L
    finally
      tpch.close()
      cluster.close()
  }

end ClusterRemoteFilesTest
