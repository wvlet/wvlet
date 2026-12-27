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

  private val api = AwsJsonApi(
    "ecs",
    "AmazonEC2ContainerServiceV20141113",
    config.region,
    config.endpoint.getOrElse(s"https://ecs.${config.region}.amazonaws.com"),
    credentials
  )

  // `arn` is None until an answer names the container
  private case class Launched(
      id: String,
      since: Long,
      arn: Option[String] = None,
      ended: Option[String] = None
  )

  private val launches = ConcurrentHashMap[TaskAttempt, Launched]()

  // When to ask ECS about the containers again, and how often it failed in a row. `check` runs in
  // one thread at a time
  @volatile
  private var nextLook = 0L

  @volatile
  private var failures = 0

  override def showsCode: Boolean = true

  override def launch(launch: QuerierLaunch): Option[String] =
    launches.put(launch.attempt, Launched(launch.id, clock()))
    val answer =
      try
        repeating(api.call("RunTask", runTask(launch)))
      catch
        case e: AwsApiException =>
          if !e.canRetry then
            // Nothing was started
            launches.remove(launch.attempt)
          // An error may quote the request
          throw IllegalStateException(e.getMessage.replace(launch.code, "***"))
    answer.objects("tasks").headOption.flatMap(_.string("taskArn")) match
      case Some(arn) =>
        val isWanted =
          launches.computeIfPresent(launch.attempt, (_, l) => l.copy(arn = Some(arn))) != null
        if !isWanted then
          // `stop` came before the container had a name
          stopContainer(arn, GivenUp)
        Some(arn)
      case None =>
        launches.remove(launch.attempt)
        val why = answer
          .objects("failures")
          .map(f => (f.string("reason") ++ f.string("detail")).mkString(": "))
          .mkString(", ")
        throw IllegalStateException(s"ECS started no container: ${why}")

  private def runTask(launch: QuerierLaunch): JSONObject = obj(
    "cluster"        -> JSONString(config.cluster),
    "taskDefinition" -> JSONString(config.taskDefinition),
    "count"          -> JSONLong(1),
    "clientToken"    -> JSONString(launch.id),
    "startedBy"      -> JSONString(startedBy(launch.id)),
    "launchType"     -> Option.when(config.capacityProvider.isEmpty)(JSONString(config.launchType)),
    "capacityProviderStrategy" ->
      config
        .capacityProvider
        .map(p => JSONArray(IndexedSeq(obj("capacityProvider" -> JSONString(p))))),
    "networkConfiguration" ->
      obj(
        "awsvpcConfiguration" ->
          obj(
            "subnets"        -> arr(config.subnets),
            "securityGroups" ->
              Option.when(config.securityGroups.nonEmpty)(arr(config.securityGroups)),
            // Always said, as the default isn't documented for RunTask
            "assignPublicIp" ->
              JSONString(
                if config.publicIp then
                  "ENABLED"
                else
                  "DISABLED"
              )
          )
      ),
    "overrides" ->
      obj(
        "containerOverrides" ->
          JSONArray(
            IndexedSeq(
              obj(
                "name"    -> JSONString(config.container),
                "command" ->
                  arr(QuerierLauncher.arguments(pool, config.server, config.folder, launch)),
                "environment" ->
                  JSONArray(
                    IndexedSeq(
                      obj(
                        "name"  -> JSONString(QuerierLauncher.CodeVariable),
                        "value" -> JSONString(launch.code)
                      )
                    )
                  )
              )
            )
          )
      )
  )

  // The same call again after a pause, if it may succeed then
  private def repeating[A](call: => A): A =
    var result  = Option.empty[A]
    var attempt = 1
    while result.isEmpty do
      try
        result = Some(call)
      catch
        case e: AwsApiException if e.canRetry && attempt < MaxAttempts =>
          debug(s"Calling ECS for ${pool} again: ${e.code}")
          Thread.sleep((pauseMillis << (attempt - 1)) + (Math.random() * pauseMillis).toLong)
          attempt += 1
    result.get

  override def resume(attempt: TaskAttempt, launchId: String, container: Option[String]): Unit =
    launches.put(attempt, Launched(launchId, clock(), container))

  override def check(attempts: Seq[TaskAttempt]): Map[TaskAttempt, LaunchedQueriers] =
    val known = attempts.flatMap(a => Option(launches.get(a)).map(a -> _))
    if clock() >= nextLook && known.exists(_._2.ended.isEmpty) then
      try
        look(known.filter(_._2.ended.isEmpty))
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
        case (a, Launched(id, _, _, Some(why))) =>
          a -> LaunchedQueriers(0, Map(id -> why))
        case (a, Launched(_, _, Some(_), None)) =>
          a -> LaunchedQueriers(1)
      }
      .toMap

  private def look(open: Seq[(TaskAttempt, Launched)]): Unit = open
    .collect { case (a, l @ Launched(_, _, Some(arn), _)) =>
      arn -> (a, l)
    }
    .grouped(MaxDescribed)
    .foreach { page =>
      val byArn  = page.toMap
      val answer = api.call(
        "DescribeTasks",
        obj("cluster" -> JSONString(config.cluster), "tasks" -> arr(page.map(_._1)))
      )
      def ended(arn: String, why: String): Unit = byArn
        .get(arn)
        .foreach((a, _) => launches.computeIfPresent(a, (_, l) => l.copy(ended = Some(why))))
      answer
        .objects("tasks")
        .filter(_.string("lastStatus").contains("STOPPED"))
        .foreach(t => t.string("taskArn").foreach(ended(_, reasonOf(t))))
      for
        f   <- answer.objects("failures")
        arn <- f.string("arn")
        // ECS may not show a container right after its start
        if f.string("reason").contains("MISSING") &&
          byArn.get(arn).exists((_, l) => clock() - l.since > UnseenMillis)
      do
        ended(arn, "ECS doesn't know its container any more")
    }

  // Such as "Essential container in task exited; OutOfMemoryError: ...; exit code 137"
  private def reasonOf(task: JSONObject): String =
    val container = task.objects("containers").find(_.string("name").contains(config.container))
    val parts     =
      task.string("stoppedReason").orElse(task.string("stopCode")).toSeq ++
        container.flatMap(_.string("reason")) ++
        container
          .flatMap(_.field("exitCode"))
          .collect { case JSONLong(n) =>
            s"exit code ${n}"
          }
    s"its container stopped: ${parts.mkString("; ")}"

  // Also after a report, when the container is about to end: one that hangs would cost money
  override def stop(attempt: TaskAttempt, hasReported: Boolean): Unit = Option(
    launches.remove(attempt)
  ).filter(_.ended.isEmpty)
    .foreach { l =>
      val reason =
        if hasReported then
          "Its task has ended"
        else
          GivenUp
      try
        l.arn.fold(find(l.id))(Seq(_)).foreach(stopContainer(_, reason))
      catch
        case NonFatal(e) =>
          // The querier ends by itself, as the server refuses it
          warn(s"Could not stop the container of launch ${l.id} on ${pool}: ${e.getMessage}")
    }

  private def stopContainer(arn: String, reason: String): Unit = repeating(
    api.call(
      "StopTask",
      obj(
        "cluster" -> JSONString(config.cluster),
        "task"    -> JSONString(arn),
        "reason"  -> JSONString(reason)
      )
    )
  )

  // The containers of a launch whose answer never came. ECS may show them only after a while
  private def find(launchId: String): Seq[String] =
    def once() = repeating(
      api.call(
        "ListTasks",
        obj("cluster" -> JSONString(config.cluster), "startedBy" -> JSONString(startedBy(launchId)))
      )
    ).strings("taskArns")
    Iterator
      .tabulate(FindAttempts) { i =>
        if i > 0 then
          Thread.sleep(pauseMillis * 3)
        once()
      }
      .find(_.nonEmpty)
      .getOrElse(Nil)

  override def close(): Unit = api.close()

end EcsQuerierLauncher

object EcsQuerierLauncher:
  private val GivenUp = "The wvlet server gave its launch up"

  private val MaxAttempts  = 5
  private val FindAttempts = 3

  // The limit of DescribeTasks
  private val MaxDescribed = 100

  // ECS allows 20 such calls a second in an account
  private val LookMillis = 5000L

  private val UnseenMillis = 120000L

  private[job] def startedBy(launchId: String): String = s"wvlet/${launchId}"
