package wvlet.lang.runner

import wvlet.lang.engine.catalog.lstore.DatabaseStoreOptions
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.io.File
import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

/**
  * The stages of one flow in processes that share only a real S3 API. Runs only with
  * `WVLET_LSTORE_S3_TEST` and `WVLET_LSTORE_S3_ENDPOINT`, like `S3CompatibleStoreTest`
  * (`design/testing.md`)
  */
class S3CompatibleFlowStagesTest extends UniTest:

  // sbt loads test classes through a URLClassLoader, so java.class.path alone misses them
  private def testClassPath: String =
    val urls =
      Iterator
        .iterate(getClass.getClassLoader)(_.getParent)
        .takeWhile(_ != null)
        .collect { case u: URLClassLoader =>
          u.getURLs.toSeq.map(url => Path.of(url.toURI).toString)
        }
        .flatten
    (urls.toSeq :+ sys.props("java.class.path")).mkString(File.pathSeparator)

  /** A new process for each task. The `together` stages get theirs only once all of them run */
  private class ProcessLauncher(together: Set[String], before: FlowStageTask => Unit)
      extends FlowStageLauncher:
    val tasks           = ConcurrentLinkedQueue[FlowStageTask]()
    val pids            = ConcurrentLinkedQueue[Long]()
    private val barrier = CyclicBarrier(together.size)

    override def run(task: FlowStageTask, heartbeat: () => Unit): FlowStageOutcome =
      val dir = Files.createTempDirectory("wvlet-querier").toRealPath()
      val log = dir.resolve("log").toFile
      val p   = ProcessBuilder(
        Path.of(sys.props("java.home"), "bin", "java").toString,
        "-Xmx512m",
        "--add-modules",
        "jdk.incubator.vector",
        s"-Duser.home=${dir}",
        "-cp",
        testClassPath,
        "wvlet.lang.runner.FlowStageProcess",
        dir.resolve("work").toString
      ).directory(dir.toFile).redirectError(log).start()
      try
        val out = p.inputReader()
        out.readLine() shouldBe "ready"
        pids.add(p.pid())
        if together.contains(task.stage) then
          barrier.await(60, TimeUnit.SECONDS)
        before(task)
        tasks.add(task)
        val in = p.outputWriter()
        in.write(task.toJson)
        in.close()
        val result = out.lines().toList.asScala.lastOption
        if !p.waitFor(60, TimeUnit.SECONDS) || p.exitValue() != 0 then
          throw IllegalStateException(
            s"Stage ${task.stage} failed:\n${Files.readString(log.toPath)}"
          )
        FlowStageOutcome.fromJson(result.get)
      finally
        p.destroyForcibly()

    end run

  end ProcessLauncher

  test("should pass tables between 4 processes at once through one database") {
    (sys.env.get("WVLET_LSTORE_S3_TEST"), sys.env.get("WVLET_LSTORE_S3_ENDPOINT")) match
      case (Some(prefix), Some(endpoint)) =>
        val uri    = s"${prefix.stripSuffix("/")}/stages-${ULID.newULIDString.toLowerCase}"
        val region = sys.env.getOrElse("AWS_REGION", "us-east-1")
        val p      = RemoteStagesProject(
          Map(
            "wvlet.json"  -> "{}",
            "models/n.wv" -> "model numbers = {\n  from [[1], [2], [3], [4], [5], [6]] as t(id)\n}",
            "flows/run.wv" ->
              s"""flow F = {
                 |  stage src = from numbers
                 |${(1 to 4)
                  .map(i => s"  stage part${i} = from src | select id, id * ${i} as v")
                  .mkString("\n")}
                 |  stage total = merge part1, part2, part3, part4
                 |  stage summary = from total | agg count(*) as n, v.sum as s
                 |}""".stripMargin
          ),
          Map(
            "lstore"      -> uri,
            "s3Endpoint"  -> endpoint,
            "s3PathStyle" -> true,
            "s3Region"    -> region
          )
        )
        var changed  = false
        val parts    = (1 to 4).map(i => s"part${i}").toSet
        val launcher = ProcessLauncher(
          parts,
          t =>
            if parts.contains(t.stage) then
              p.synchronized {
                if !changed then
                  changed = true
                  p.overwrite(t.runId, "src", 1000)
              }
        )
        try
          val r = p.run("F", launcher)
          r.stageResults.flatMap(_.error).map(_.getMessage) shouldBe Nil
          r.isSuccess shouldBe true
          changed shouldBe true
          p.rows(r, "summary") shouldBe Seq(Seq(24L, 210L))
          // Each of the 7 stages had a process of its own
          launcher.pids.asScala.toSet.size shouldBe 7
          launcher
            .tasks
            .asScala
            .foreach { t =>
              val json = t.toJson
              Seq(p.dir.toString, sys.env("AWS_SECRET_ACCESS_KEY"), sys.env("AWS_ACCESS_KEY_ID"))
                .filter(json.contains) shouldBe Nil
            }
        finally
          val options = DatabaseStoreOptions
            .default
            .withEndpoint(endpoint)
            .withPathStyle(true)
            .withRegion(region)
          val storage = LogDatabases.storage(uri, options)
          storage.deleteAll(storage.list("", limit = Int.MaxValue))
      case _ =>
        skip("Set WVLET_LSTORE_S3_TEST and WVLET_LSTORE_S3_ENDPOINT to run")
  }

end S3CompatibleFlowStagesTest

/** A process of [[S3CompatibleFlowStagesTest]]: runs the task of its standard input in a folder */
object FlowStageProcess:
  def main(args: Array[String]): Unit =
    println("ready")
    val task = FlowStageTask.fromJson(String(System.in.readAllBytes(), "UTF-8"))
    println(FlowStageTask.run(task, args.head).toJson)
