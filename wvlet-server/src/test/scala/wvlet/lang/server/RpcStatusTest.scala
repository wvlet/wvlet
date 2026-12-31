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

import wvlet.lang.api.StatusCode
import wvlet.uni.http.HttpStatus
import wvlet.uni.http.ServiceStatus
import wvlet.uni.test.UniTest

import java.nio.file.Files

class RpcStatusTest extends UniTest:
  private def statusOf(code: StatusCode): Int = RpcStatus.of(code.newException("x")).httpStatus.code

  test("should answer a caller's mistake with a status that clients don't send again") {
    statusOf(StatusCode.INVALID_ARGUMENT) shouldBe 400
    statusOf(StatusCode.PERMISSION_DENIED) shouldBe 403
    statusOf(StatusCode.QUERY_NOT_FOUND) shouldBe 404
    statusOf(StatusCode.NOT_IMPLEMENTED) shouldBe 501
  }

  test("should answer a failure of the server with a status that clients send again") {
    StatusCode
      .values
      .filter(_.isInternalError)
      .toList
      .appendedAll(
        List(
          StatusCode.UNEXPECTED_STATE,
          StatusCode.NON_RETRYABLE_INTERNAL_ERROR,
          StatusCode.COMMIT_CONFLICT,
          StatusCode.QUERY_EXECUTION_FAILURE
        )
      )
      .foreach { code =>
        s"${code} ${statusOf(code)}" shouldBe s"${code} 500"
      }
    statusOf(StatusCode.RESOURCE_EXHAUSTED) shouldBe HttpStatus.TooManyRequests_429.code
    RpcStatus.of(IllegalStateException("x")).httpStatus.code shouldBe 500
  }

  test("should answer an error without the secrets of URLs, whatever its type") {
    val message = "Could not read https://user:hunter2@host/a?sig=abcdef"
    Seq(
      IllegalStateException(message)                            -> 500,
      StatusCode.INVALID_ARGUMENT.newException(message)         -> 400,
      ServiceStatus.PERMISSION_DENIED_U14.newException(message) -> 403
    ).foreach { (e, status) =>
      val r = RpcStatus.responseOf(e)
      r.statusCode shouldBe status
      val text = r.contentAsString.get
      text shouldContain "Could not read"
      text shouldNotContain "hunter2"
      text shouldNotContain "abcdef"
    }
    // Without the status that getMessage starts with
    RpcStatus
      .responseOf(ServiceStatus.NOT_FOUND_U5.newException("no run x"))
      .contentAsString
      .get shouldContain "\"no run x\""
    RpcStatus.responseOf(NullPointerException()).contentAsString.get shouldContain
      "NullPointerException"
  }

  test("should log the errors of the server, but not those of a caller") {
    val log =
      CapturedLog.of(Files.createTempFile("wvlet-errors", ".log")) {
        ErrorLog.ofServer("on /a", StatusCode.INVALID_ARGUMENT.newException("wrong name"))
        ErrorLog.ofServer("on /b", StatusCode.UNEXPECTED_STATE.newException("no session"))
        ErrorLog.ofServer("on /c", IllegalStateException("https://user:hunter2@host/"))
      }
    log shouldNotContain "wrong name"
    log shouldContain "on /b"
    log shouldContain "no session"
    log shouldContain "on /c"
    log shouldNotContain "hunter2"
  }

end RpcStatusTest
