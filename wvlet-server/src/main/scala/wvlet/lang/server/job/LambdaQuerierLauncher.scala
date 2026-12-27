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
import wvlet.uni.json.JSON.JSONString

/**
  * Starts each querier by an asynchronous invocation of an AWS Lambda function, which runs
  * `runner.py --lambda`.
  *
  *   - Lambda may deliver an event twice, so a second process that shows the code is no sign of a
  *     stranger here. Only destinations that the function's owner sets up get to see events.
  *   - AWS neither tells how an invocation went nor stops one. The querier ends by itself: a
  *     heartbeat tells it of a cancel, and it watches the function's deadline.
  *
  * @param pauseMillis
  *   the first pause between repeated calls
  */
class LambdaQuerierLauncher(
    pool: String,
    config: LambdaLauncherConfig,
    credentials: AwsCredentialsProvider = AwsCredentialsProvider.default,
    pauseMillis: Long = 1000
) extends QuerierLauncher:

  private val api = AwsApi(
    "lambda",
    config.region,
    config.endpoint.getOrElse(s"https://lambda.${config.region}.amazonaws.com"),
    credentials
  )

  override def showsCode: Boolean = false

  override def launch(launch: QuerierLaunch): Option[String] =
    val event = obj(
      "arguments" -> arr(QuerierLauncher.arguments(pool, config.server, config.folder, launch)),
      "code"      -> JSONString(launch.code)
    )
    try
      // Repeated after a lost answer, it may run twice, and the second one is refused
      AwsApi.repeating(pauseMillis)(
        api.post(
          s"/2015-03-31/functions/${config.function}/invocations",
          Seq("content-type" -> "application/json", "x-amz-invocation-type" -> "Event"),
          event.toJSON,
          config.qualifier.map("Qualifier" -> _).toSeq
        )
      )
    catch
      case e: AwsApiException =>
        // An error may quote the request
        throw IllegalStateException(e.getMessage.replace(launch.code, "***"))
    None

  override def check(attempts: Seq[TaskAttempt]): Map[TaskAttempt, LaunchedQueriers] = Map.empty

  override def stop(attempt: TaskAttempt, hasReported: Boolean): Unit = ()

  override def close(): Unit = api.close()

end LambdaQuerierLauncher
