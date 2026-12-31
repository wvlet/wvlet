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

import com.sun.net.httpserver.HttpServer
import wvlet.lang.api.v1.frontend.ClusterWorkerStatus
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.Profile
import wvlet.lang.engine.distributed.ClusterOptions
import wvlet.lang.engine.distributed.ClusterToken
import wvlet.lang.engine.distributed.ClusterWorkerMain
import wvlet.lang.engine.distributed.EcsTaskAddress
import wvlet.lang.engine.distributed.ExecutionMode
import wvlet.lang.engine.distributed.ScalingPolicy
import wvlet.lang.engine.distributed.WorkerLauncher
import wvlet.lang.server.job.EcsLauncherConfig
import wvlet.lang.server.job.EcsWorkerConfig
import wvlet.lang.server.job.EcsWorkerStarter
import wvlet.lang.server.job.FakeEcs
import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.test.UniTest

import java.io.File
import java.net.InetAddress
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*
import scala.util.Try

/**
  * A server whose cluster workers are containers of [[FakeEcs]]. Each container is a real worker
  * process, with what ECS and the task definition give it
  */
class EcsClusterWorkersTest extends UniTest:
  private val token    = "ecs-cluster-token"
  private val logDir   = File("target/ecs-cluster-workers")
  private val lineitem = File("spec/tpch/data/lineitem.parquet").getAbsolutePath
  private val query    =
    s"from '${lineitem}' group by l_returnflag agg l_quantity.sum as q order by l_returnflag"

  private def eventually(what: String, seconds: Int = 60)(cond: => Boolean): Unit =
    val deadline = System.currentTimeMillis() + seconds * 1000L
    while !cond && System.currentTimeMillis() < deadline do
      Thread.sleep(20)
    if !cond then
      fail(s"Timed out waiting for ${what}")

  /** Runs a process for each container, until it ends or ECS stops it */
  private class Containers(ecs: FakeEcs) extends AutoCloseable:
    val processes = ConcurrentHashMap[String, Process]()
    val logs      = ConcurrentLinkedQueue[File]()

    private val metadata = HttpServer.create(
      InetSocketAddress(InetAddress.getLoopbackAddress, 0),
      0
    )

    metadata.createContext(
      "/",
      x =>
        val body = """{"Name": "querier", "Networks": [
               {"NetworkMode": "awsvpc", "IPv4Addresses": ["127.0.0.1"]}]}""".getBytes(UTF_8)
        x.sendResponseHeaders(200, body.length)
        x.getResponseBody.write(body)
        x.close()
    )

    metadata.start()

    ecs.onStart =
      c =>
        logDir.mkdirs()
        val java = ProcessHandle.current().info().command().get()
        val log  = File(logDir, s"${System.nanoTime()}.log")
        logs.add(log)
        val pb = ProcessBuilder(
          (
            Seq(
              java,
              "-Xmx512m",
              "-Dwvlet.engine.parallelism=2",
              "-cp",
              WorkerLauncher.LocalProcess.currentClasspath,
              ClusterWorkerMain.getClass.getName.stripSuffix("$")
            ) ++ workerArguments(c.command)
          )*
        ).redirectErrorStream(true).redirectOutput(log)
        pb.environment().put(ClusterToken.Env, token)
        pb.environment()
          .put(
            EcsTaskAddress.MetadataEnv,
            s"http://localhost:${metadata.getAddress.getPort}/v4/container"
          )
        val p = pb.start()
        processes.put(c.arn, p)
        p.onExit()
          .thenRun(() =>
            ecs.end(
              c.arn,
              FakeEcs.Stopped("Essential container in task exited", exitCode = Some(p.exitValue()))
            )
          )

    ecs.onStop = arn => Option(processes.get(arn)).foreach(_.destroy())

    // As `wvlet cluster worker` passes them on
    private def workerArguments(command: Seq[String]): Seq[String] =
      command.take(2) shouldBe Seq("cluster", "worker")
      command
        .drop(2)
        .grouped(2)
        .flatMap {
          case Seq(s"--${name}-seconds", n) =>
            Seq(s"--${name}-millis", s"${n}000")
          case Seq("--port", _) =>
            // These containers share a network interface
            Seq("--port", "0")
          case other =>
            other
        }
        .toSeq

    def exitCodes: Seq[Int] = processes.values.asScala.map(_.exitValue()).toSeq

    override def close(): Unit =
      processes.values.asScala.foreach(_.destroyForcibly())
      metadata.stop(0)

  end Containers

  private def withServer(policy: ScalingPolicy)(
      f: (QueryService, ServerCluster, FakeEcs, Containers) => Unit
  ): Unit =
    // Jobs that wait for a worker of the cluster ask for one each
    val work   = Files.createTempDirectory("wvlet-ecs-workers").toRealPath()
    val queues = Files.writeString(
      work.resolve("queues.jsonc"),
      """{"queues": {"batch": {"target": "cluster"}},
          "selectors": [{"clientTag": "batch", "queue": "batch"}]}"""
    )
    val ecs        = FakeEcs()
    val containers = Containers(ecs)
    val workers    = ServerWorkersConfig(policy, logDir.getPath).withStarter(port =>
      EcsWorkerStarter(
        EcsWorkerConfig(
          EcsLauncherConfig(
            "us-east-1",
            "c",
            "workers",
            "querier",
            Seq("subnet-1"),
            s"http://127.0.0.1:${port}",
            endpoint = Some(ecs.endpoint)
          ),
          cpus = 2
        ),
        AwsCredentialsProvider.static(AwsCredentials("AKID", "SECRET")),
        pauseMillis = 5,
        lookMillis = 50
      )
    )
    val config = ServerClusterConfig(
      "127.0.0.1",
      0,
      ClusterToken(token),
      Some(ExecutionMode.Distributed),
      ClusterOptions().withLiveSizing(true),
      workers = Some(workers)
    )
    try
      WvletServer
        .testDesign(WvletServerConfig(workDir = work.toString, queues = Some(queues.toString)))
        .bindInstance[Profile](Profile.defaultWvletProfile)
        .bindInstance[ServerCluster](ServerCluster(Some(config)))
        .onShutdown(_.close())
        .withSession { session =>
          val cluster = session.build[ServerCluster]
          cluster.start()
          f(session.build[QueryService], cluster, ecs, containers)
        }
      // The server stops the workers that it has left
      eventually("every container to end")(containers.processes.values.asScala.forall(!_.isAlive))
    finally
      containers.close()
      ecs.close()

  end withServer

  /** Runs queries of several clients during `f`, and returns how many succeeded */
  private def underLoad(service: QueryService)(f: AtomicInteger => Unit): Int =
    val isOn    = AtomicBoolean(true)
    val ran     = AtomicInteger()
    val errors  = ConcurrentLinkedQueue[String]()
    val clients = (1 to 6).map { i =>
      Thread
        .ofPlatform()
        .start { () =>
          while isOn.get() && errors.isEmpty do
            try
              val id =
                service
                  .enqueue(
                    QueryRequest(
                      query = query,
                      querySelection = QuerySelection.All,
                      sessionId = Some(s"s${i}"),
                      clientTag = Some("batch")
                    )
                  )
                  .queryId
              eventually(s"query ${id}")(service.detail(id).summary.status.isFinished)
              service.detail(id).errors.foreach(e => errors.add(e.toString))
              ran.incrementAndGet()
            catch
              case e: Throwable =>
                errors.add(e.toString)
        }
    }
    val result = Try(f(ran))
    isOn.set(false)
    clients.foreach(_.join(60_000))
    // The cause, when `f` waited in vain for queries
    errors.asScala.toSeq shouldBe Nil
    result.get
    ran.get()

  end underLoad

  private def queriesOf(ran: AtomicInteger, n: Int): Unit =
    val before = ran.get()
    eventually(s"${n} queries")(ran.get() >= before + n)

  test("should go from 0 to 2 containers and back under load, and rerun nothing") {
    withServer(ScalingPolicy(maxWorkers = 2, idleMillis = 4_000)) {
      (service, cluster, ecs, containers) =>
        val coordinator = cluster.cluster.get.coordinator
        ecs.all shouldBe Nil
        underLoad(service) { ran =>
          eventually("2 workers", 30)(coordinator.liveWorkers == 2)
          queriesOf(ran, 10)
          // The address comes from the metadata of the task
          containers
            .logs
            .asScala
            .foreach { log =>
              Files.readString(log.toPath) shouldContain " http://127.0.0.1:"
            }
        }
        eventually("no container")(ecs.running.isEmpty)
        eventually("no process")(containers.processes.values.asScala.forall(!_.isAlive))
        coordinator.members.values.forall(_._1 == ClusterWorkerStatus.LEFT) shouldBe true
        containers.exitCodes.distinct shouldBe Seq(0)
        coordinator.stats.lostWorkers.get() shouldBe 0L
        coordinator.stats.taskRetries.get() shouldBe 0L
        coordinator.stats.queryRetries.get() shouldBe 0L
        ecs.calls("RunTask").foreach(_.body.toJSON.contains(token) shouldBe false)

        // And again from 0
        underLoad(service)(queriesOf(_, 1)) >= 1 shouldBe true
    }
  }

  test("should drain a container that ECS stops, and go on when one is killed") {
    withServer(ScalingPolicy(maxWorkers = 2, minWorkers = 2)) {
      (service, cluster, ecs, containers) =>
        val coordinator = cluster.cluster.get.coordinator
        underLoad(service) { ran =>
          eventually("2 workers", 30)(coordinator.liveWorkers == 2)
          queriesOf(ran, 5)
          // As for an interrupted Spot task
          val first = containers.processes.get(ecs.running.head.arn)
          first.destroy()
          first.waitFor(60, TimeUnit.SECONDS) shouldBe true
          first.exitValue() shouldBe 0
          coordinator.stats.lostWorkers.get() shouldBe 0L
          coordinator.stats.queryRetries.get() shouldBe 0L
          eventually("another worker")(ecs.all.size == 3 && coordinator.liveWorkers == 2)

          containers.processes.get(ecs.running.head.arn).destroyForcibly()
          eventually("one more worker")(ecs.all.size == 4 && coordinator.liveWorkers == 2)
          queriesOf(ran, 5)
        }
    }
  }

end EcsClusterWorkersTest
