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

import wvlet.lang.server.job.AwsJsonApi.*
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.json.JSON.*

/**
  * ECS started no container for a request.
  *
  * @param isUnsure
  *   whether it may have started one without telling
  */
class EcsStartException(message: String, val isUnsure: Boolean)
    extends IllegalStateException(message)

/**
  * The calls of AWS ECS that start, watch, and stop containers of one task definition.
  *
  * @param pauseMillis
  *   the first pause between repeated calls
  */
class EcsApi(
    config: EcsLauncherConfig,
    credentials: AwsCredentialsProvider,
    pauseMillis: Long
) extends AutoCloseable:
  import EcsApi.*

  private val api = AwsJsonApi(
    "ecs",
    "AmazonEC2ContainerServiceV20141113",
    config.region,
    config.endpoint.getOrElse(s"https://ecs.${config.region}.amazonaws.com"),
    credentials
  )

  /**
    * Starts one container, also when the call is repeated with the same `clientToken`, and returns
    * the ARN of its task. Whoever may describe the tasks can read `startedBy`, `command`, and
    * `environment`
    */
  def start(
      clientToken: String,
      startedBy: String,
      command: Seq[String],
      environment: Seq[(String, String)] = Nil
  ): String =
    val request  = runTask(clientToken, startedBy, command, environment)
    var isUnsure = false
    val answer   =
      try
        repeating {
          try
            api.call("RunTask", request)
          catch
            case e: AwsApiException =>
              isUnsure ||= e.canRetry
              throw e
        }
      catch
        case e: AwsApiException =>
          throw EcsStartException(e.getMessage, isUnsure)
    answer
      .objects("tasks")
      .headOption
      .flatMap(_.string("taskArn"))
      .getOrElse {
        val why = answer
          .objects("failures")
          .map(f => (f.string("reason") ++ f.string("detail")).mkString(": "))
          .mkString(", ")
        throw EcsStartException(s"ECS started no container: ${why}", isUnsure = false)
      }

  end start

  private def runTask(
      clientToken: String,
      startedBy: String,
      command: Seq[String],
      environment: Seq[(String, String)]
  ): JSONObject = obj(
    "cluster"        -> JSONString(config.cluster),
    "taskDefinition" -> JSONString(config.taskDefinition),
    "count"          -> JSONLong(1),
    "clientToken"    -> JSONString(clientToken),
    "startedBy"      -> JSONString(startedBy),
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
                "name"        -> JSONString(config.container),
                "command"     -> arr(command),
                "environment" ->
                  Option.when(environment.nonEmpty)(
                    JSONArray(
                      environment
                        .map((k, v) => obj("name" -> JSONString(k), "value" -> JSONString(v)))
                        .toIndexedSeq
                    )
                  )
              )
            )
          )
      )
  )

  /** The same call again after a pause, if it may succeed then */
  def repeating[A](call: => A): A = AwsApi.repeating(pauseMillis)(call)

  /** Of at most [[MaxDescribed]] tasks */
  def describe(arns: Seq[String]): JSONObject = api.call(
    "DescribeTasks",
    obj("cluster" -> JSONString(config.cluster), "tasks" -> arr(arns))
  )

  def isStopped(o: JSONObject): Boolean = o.string("lastStatus").contains("STOPPED")

  /** Whether the task's own container ended. Its network is taken down long after */
  def hasEnded(task: JSONObject): Boolean = isStopped(task) || containerOf(task).exists(isStopped)

  private def containerOf(task: JSONObject): Option[JSONObject] = task
    .objects("containers")
    .find(_.string("name").contains(config.container))

  /** Such as "Essential container in task exited; OutOfMemoryError: ...; exit code 137" */
  def reasonOf(task: JSONObject): String =
    val container = containerOf(task)
    val parts     =
      task.string("stoppedReason").orElse(task.string("stopCode")).toSeq ++
        container.flatMap(_.string("reason")) ++
        container
          .flatMap(_.field("exitCode"))
          .collect { case JSONLong(n) =>
            s"exit code ${n}"
          }
    s"its container stopped: ${parts.mkString("; ")}"

  /** The command that `start` gave to a task */
  def commandOf(task: JSONObject): Seq[String] = task
    .field("overrides")
    .collect { case o: JSONObject =>
      o.objects("containerOverrides").flatMap(_.strings("command"))
    }
    .getOrElse(Nil)

  def stop(arn: String, reason: String): Unit = repeating(
    api.call(
      "StopTask",
      obj(
        "cluster" -> JSONString(config.cluster),
        "task"    -> JSONString(arn),
        "reason"  -> JSONString(reason)
      )
    )
  )

  /** The ARNs of the running tasks that `startedBy` was given for */
  def startedFor(startedBy: String): Seq[String] = list("startedBy" -> startedBy)

  /** The ARNs of the running tasks of the task definition's family */
  def ofFamily: Seq[String] = list(
    "family" -> config.taskDefinition.split('/').last.takeWhile(_ != ':')
  )

  private def list(filter: (String, String)): Seq[String] =
    Iterator
      .unfold(Option(Option.empty[String])) {
        _.map { token =>
          val answer = api.call(
            "ListTasks",
            obj(
              "cluster"   -> JSONString(config.cluster),
              filter._1   -> JSONString(filter._2),
              "nextToken" -> token.map(JSONString(_))
            )
          )
          answer.strings("taskArns") -> answer.string("nextToken").map(Some(_))
        }
      }
      .flatten
      .toSeq

  override def close(): Unit = api.close()

end EcsApi

object EcsApi:
  /** The limit of DescribeTasks */
  val MaxDescribed: Int = 100

end EcsApi
