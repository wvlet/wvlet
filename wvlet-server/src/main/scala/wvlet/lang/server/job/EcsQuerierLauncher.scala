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
package wvlet.lang.server.job

import wvlet.lang.api.v1.job.TaskAttempt
import wvlet.lang.server.job.AwsJsonApi.*
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.json.JSON.*
import wvlet.uni.log.LogSupport

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * Starts each querier in a container of its own on AWS ECS.
  *
  *   - `clientToken` is the id of the launch, so a call that is repeated after a lost answer starts
  *     one container.
  *   - `startedBy` names the launch too, which finds its container when the answer never came, or a
  *     server that is gone had asked for it. No other container is ever stopped.
  *   - The overrides show the ids of the attempt and the one-time code to whoever may describe the
  *     containers. They hold neither the command nor a token.
  *
  * @param pauseMillis
  *   the first pause between repeated calls
  */
class EcsQuerierLauncher(
    pool: String,
    config: EcsLauncherConfig,
    credentials: AwsCredentialsProvider = AwsCredentialsProvider.default,
    pauseMillis: Long = 1000,
    clock: () => Long = () => System.currentTimeMillis()
) extends QuerierLauncher
    with LogSupport:
  import EcsQuerierLauncher.*

  private val api = EcsApi(config, credentials, pauseMillis)

  // `arn` is None until an answer names the container
  private case class Launched(
      id: String,
      since: Long,
      arn: Option[String] = None,
      ended: Option[String] = None,
      // Not while other containers of the same ECS task may still run
      isStopped: Boolean = false,
      isResumed: Boolean = false
  )

  private val launches = ConcurrentHashMap[TaskAttempt, Launched]()

  // When to ask ECS about the containers again, and how often it failed in a row. `check` runs in
  // one thread at a time
  @volatile
  private var nextLook = 0L

  @volatile
  private var failures = 0

  @volatile
  private var nextSweep = 0L

  override def showsCode: Boolean = true

  override def launch(launch: QuerierLaunch): Option[String] =
    launches.put(launch.attempt, Launched(launch.id, clock()))
    val arn =
      try
        api.start(
          launch.id,
          startedBy(launch.id),
          QuerierLauncher.arguments(pool, config.server, config.folder, launch),
          Seq(QuerierLauncher.CodeVariable -> launch.code)
        )
      catch
        case e: EcsStartException =>
          if !e.isUnsure then
            launches.remove(launch.attempt)
          // An error may quote the request
          throw IllegalStateException(e.getMessage.replace(launch.code, "***"))
    val isWanted =
      launches.computeIfPresent(launch.attempt, (_, l) => l.copy(arn = Some(arn))) != null
    if !isWanted then
      // `stop` came before the container had a name
      api.stop(arn, GivenUp)
    Some(arn)

  end launch

  override def resume(attempt: TaskAttempt, launchId: String, container: Option[String]): Unit =
    launches.put(attempt, Launched(launchId, clock(), container, isResumed = true))

  override def check(attempts: Seq[TaskAttempt]): Map[TaskAttempt, LaunchedQueriers] =
    val known = attempts.flatMap(a => Option(launches.get(a)).map(a -> _))
    if clock() >= nextLook && known.exists(_._2.ended.isEmpty) then
      try
        val open = known.filter(_._2.ended.isEmpty)
        open.foreach(nameResumed(_, _))
        look(open.flatMap((a, _) => Option(launches.get(a)).map(a -> _)))
        failures = 0
      catch
        case e: AwsApiException =>
          // It says nothing about the containers
          failures += 1
          warn(s"Could not ask ECS about the containers of ${pool}: ${e.getMessage}")
      nextLook = clock() + (LookMillis << failures.min(4))
    attempts
      .flatMap(a => Option(launches.get(a)).map(a -> _))
      .collect {
        case (a, l) if l.ended.isDefined =>
          a -> LaunchedQueriers(0, l.ended.map(l.id -> _).toMap)
        case (a, l) if l.arn.isDefined =>
          a -> LaunchedQueriers(1)
      }
      .toMap

  // The server before this one ended before it wrote the name down
  private def nameResumed(attempt: TaskAttempt, l: Launched): Unit =
    if l.isResumed && l.arn.isEmpty && clock() - l.since < UnseenMillis then
      startedFor(l.id)
        .headOption
        .foreach(arn => launches.computeIfPresent(attempt, (_, l) => l.copy(arn = Some(arn))))

  private def look(open: Seq[(TaskAttempt, Launched)]): Unit = open
    .flatMap((a, l) => l.arn.map(_ -> (a, l)))
    .grouped(EcsApi.MaxDescribed)
    .foreach { page =>
      val byArn  = page.toMap
      val answer = api.describe(page.map(_._1))

      def ended(arn: String, why: String, isStopped: Boolean): Unit = byArn
        .get(arn)
        .foreach((a, _) =>
          launches.computeIfPresent(a, (_, l) => l.copy(ended = Some(why), isStopped = isStopped))
        )
      answer
        .objects("tasks")
        .foreach { t =>
          if api.hasEnded(t) then
            t.string("taskArn").foreach(ended(_, api.reasonOf(t), api.isStopped(t)))
        }
      for
        f   <- answer.objects("failures")
        arn <- f.string("arn")
        // ECS may not show a container right after its start
        if f.string("reason").contains("MISSING") &&
          byArn.get(arn).exists((_, l) => clock() - l.since > UnseenMillis)
      do
        ended(arn, "ECS doesn't know its container any more", isStopped = true)
    }

  // Also after a report, when the container is about to end: one that hangs would cost money
  override def stop(attempt: TaskAttempt, hasReported: Boolean): Unit = Option(
    launches.remove(attempt)
  ).filterNot(_.isStopped)
    .foreach { l =>
      val reason =
        if hasReported then
          "Its task has ended"
        else
          GivenUp
      try
        l.arn.fold(find(l.id))(Seq(_)).foreach(api.stop(_, reason))
      catch
        case NonFatal(e) =>
          // The querier ends by itself, as the server refuses it, and `sweep` finds one that hangs
          warn(s"Could not stop the container of launch ${l.id} on ${pool}: ${e.getMessage}")
    }

  // The containers of a launch whose answer never came. ECS may show them only after a while
  private def find(launchId: String): Seq[String] = Iterator
    .tabulate(FindAttempts) { i =>
      if i > 0 then
        Thread.sleep(pauseMillis * 3)
      api.repeating(startedFor(launchId))
    }
    .find(_.nonEmpty)
    .getOrElse(Nil)

  private def startedFor(launchId: String): Seq[String] = api.startedFor(startedBy(launchId))

  override def sweep(isOver: (TaskAttempt, String) => Boolean): Unit =
    if clock() >= nextSweep then
      nextSweep = clock() + SweepMillis
      try
        for
          page          <- api.ofFamily.grouped(EcsApi.MaxDescribed)
          task          <- api.describe(page).objects("tasks")
          arn           <- task.string("taskArn")
          (attempt, id) <- launchOf(task)
          if !api.isStopped(task) && isOver(attempt, id)
        do
          warn(s"Stopping a container of ${pool} that outlived launch ${id}")
          // The next sweep repeats what fails
          api.stop(arn, GivenUp)
      catch
        case e: AwsApiException =>
          warn(s"Could not look for old containers of ${pool}: ${e.getMessage}")

  // As `launch` asked for it
  private def launchOf(task: JSONObject): Option[(TaskAttempt, String)] =
    for
      id <- task.string("startedBy").filter(_.startsWith(StartedBy)).map(_.drop(StartedBy.length))
      attempt <- api.commandOf(task).dropWhile(_ != "--attempt").lift(1)
      case Array(job, a) <- Some(attempt.split('/'))
    yield (TaskAttempt(job, a), id)

  override def close(): Unit = api.close()

end EcsQuerierLauncher

object EcsQuerierLauncher:
  private val GivenUp = "The wvlet server gave its launch up"

  private val FindAttempts = 3

  // ECS allows 20 such calls a second in an account
  private val LookMillis = 5000L

  private val UnseenMillis = 120000L

  private val SweepMillis = 300000L

  private val StartedBy = "wvlet/"

  private[job] def startedBy(launchId: String): String = s"${StartedBy}${launchId}"
