package wvlet.lang.runner

import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.runner.FlowStageProcess.Death
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.nio.file.Files
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

/** Attempts of one stage that die at each point of its commit, or run at once, add its rows once */
class StageRequestProcessTest extends UniTest:
  LogDatabases.setStore("s3://stage-requests", MemoryObjectStore())

  private val flow =
    """flow F = {
      |  stage add = from [[1], [2]] as t(id) | append to kept
      |}""".stripMargin

  // The task that the owner sends for the stage, for a database that processes share
  private def taskFor(database: String): FlowStageTask =
    var sent = Option.empty[FlowStageTask]
    RemoteStagesProject(
      Map("f.wv"   -> flow),
      Map("lstore" -> s"s3://stage-requests/${System.nanoTime()}")
    ).run(
      "F",
      TestStageLauncher { task =>
        sent = Some(task)
        FlowStageTask.run(task, Files.createTempDirectory("wvlet-querier").toString)
      }
    )
    val task = sent.get
    task.request.isDefined shouldBe true
    task.copy(engine = task.engine.copy(properties = Map("lstore" -> database)))

  private def idsIn(database: String): Seq[Any] =
    val p = RemoteStagesProject(Map("f.wv" -> flow), Map("lstore" -> database))
    p.tableRows("kept").map(_.head)

  private def start(task: FlowStageTask, death: Option[Death], database: String): Process =
    val dir = Files.createTempDirectory("wvlet-querier").toRealPath()
    val p   = FlowStageProcess.start(
      dir,
      dir.resolve("log").toFile,
      death.map(_ -> java.nio.file.Path.of(database))
    )
    val in = p.outputWriter()
    in.write(task.toJson)
    in.close()
    p

  private def outcome(p: Process): Option[FlowStageOutcome] =
    val lines = p.inputReader().lines().toList.asScala
    p.waitFor(60, TimeUnit.SECONDS) shouldBe true
    lines.lastOption.filter(_ != "ready").map(FlowStageOutcome.fromJson)

  test("should add the rows once when an attempt is killed at any point") {
    val runs = Death
      .values
      .toSeq
      .map { death =>
        val database = Files.createTempDirectory("lstore").toRealPath().toString
        val task     = taskFor(database)
        // The database exists, so that the next file of its log is the stage's commit
        idsInNew(database)
        (death, database, task, start(task, Some(death), database))
      }
    runs.foreach { (death, database, task, killed) =>
      outcome(killed) shouldBe None
      killed.exitValue() shouldBe 9
      val landed = idsIn(database)
      if death == Death.BeforeRun then
        landed shouldBe Nil
      if death == Death.InLog || death == Death.BeforeAnswer then
        landed shouldBe Seq(1, 2)
      val retried = outcome(start(task, None, database))
      idsIn(database) shouldBe Seq(1, 2)
      // The next attempt learns the same version
      outcome(start(task, None, database)) shouldBe retried
      retried.isDefined shouldBe true
      idsIn(database) shouldBe Seq(1, 2)
    }
    // Another execution of the stage adds its rows
    val (_, database, task, _) = runs.head
    outcome(start(task.copy(request = Some(ULID.newULIDString)), None, database)).isDefined shouldBe
      true
    idsIn(database) shouldBe Seq(1, 1, 2, 2)
  }

  // Creates the database, which holds no table yet
  private def idsInNew(database: String): Unit = idsIn(database) shouldBe Nil

  test("should add the rows once when several processes run the stage at once") {
    val database = Files.createTempDirectory("lstore").toRealPath().toString
    val task     = taskFor(database)
    idsInNew(database)
    val outcomes = Seq.fill(4)(start(task, None, database)).map(outcome)
    outcomes.head.isDefined shouldBe true
    outcomes.distinct.size shouldBe 1
    idsIn(database) shouldBe Seq(1, 2)
  }

end StageRequestProcessTest
