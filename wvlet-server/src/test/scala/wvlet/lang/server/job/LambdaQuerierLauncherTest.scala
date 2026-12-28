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

import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.job.TaskAttempt
import wvlet.lang.server.job.AwsJsonApi.*
import wvlet.lang.server.job.FakeLambda.*
import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.test.UniTest

/** The Lambda launcher against [[FakeLambda]] */
class LambdaQuerierLauncherTest extends UniTest:
  private val request = QuerierLaunch(TaskAttempt("job1", "attempt1"), "launch1", "wvc_secret", 120)

  private def withLauncher(qualifier: Option[String] = None)(
      body: (LambdaQuerierLauncher, FakeLambda) => Unit
  ): Unit =
    val lambda   = FakeLambda()
    val launcher = LambdaQuerierLauncher(
      "pool",
      LambdaLauncherConfig(
        "us-east-1",
        "tasks",
        900,
        "https://wvlet.example.com",
        qualifier,
        endpoint = Some(lambda.endpoint)
      ),
      AwsCredentialsProvider.static(AwsCredentials("AKID", "SECRET")),
      pauseMillis = 5
    )
    try
      body(launcher, lambda)
    finally
      launcher.close()
      lambda.close()

  test("should send an event with the ids and the code") {
    withLauncher(Some("live")) { (launcher, lambda) =>
      launcher.launch(request) shouldBe None
      val i = lambda.invocations.head
      (i.function, i.query, i.invocationType) shouldBe ("tasks", Some("Qualifier=live"), "Event")
      i.authorization shouldContain "/us-east-1/lambda/aws4_request"
      i.authorization shouldContain "content-type;host;x-amz-date;x-amz-invocation-type"
      val event = parseObject(i.event).get
      event.v.map(_._1) shouldBe Seq("arguments", "code")
      event.string("code") shouldBe Some("wvc_secret")
      event.strings("arguments").mkString(" ") shouldBe
        "--server https://wvlet.example.com --machine pool --attempt job1/attempt1 " +
        "--runner-id launch1 --launch-seconds 120 --folder /tmp"
    }
  }

  test("should send the event again after a lost answer or a throttled call") {
    withLauncher() { (launcher, lambda) =>
      lambda.failNext(LostAnswer, Refused(429, "TooManyRequestsException"))
      launcher.launch(request)
      lambda.invocations.map(_.event).toSet.size shouldBe 1
      (lambda.invocations.size, lambda.invocations.head.query) shouldBe (3, None)
    }
  }

  test("should say why Lambda refuses a call, without the code") {
    withLauncher() { (launcher, lambda) =>
      lambda.failNext(Refused(404, "ResourceNotFoundException", "Not found: wvc_secret"))
      intercept[IllegalStateException](launcher.launch(request)).getMessage shouldBe
        "ResourceNotFoundException: Not found: ***"
      lambda.invocations.size shouldBe 1
    }
  }

  private val pool =
    """"launcher": "lambda", "cpus": 1, "memory": "2GB", "region": "us-east-1",
    "maxRunning": 5, "function": "tasks", "timeoutSeconds": 900, "server": "https://w.example.com""""

  private def parse(body: String) =
    MachineConfig.parse(s"""{"pools": {"p": {${body}}}}""").pools("p").launcher

  test("should read a pool from the machines file") {
    val c = parse(pool)
    c shouldBe LambdaLauncherConfig("us-east-1", "tasks", 900, "https://w.example.com")
    c.maxTaskSeconds shouldBe Some(840)
    def errorOf(body: String) = intercept[WvletLangException](parse(body)).getMessage
    errorOf(pool.replace("900", "60")) shouldContain "longer than 60 s"
    errorOf(pool.replace("\"tasks\"", "\"arn:aws:x\"")) shouldContain "not its ARN"
    errorOf(pool.replace("https", "http")) shouldContain "must be an https URL"
    errorOf(s"""${pool}, "cluster": "c"""") shouldContain "unknown key 'cluster'"
  }

end LambdaQuerierLauncherTest
