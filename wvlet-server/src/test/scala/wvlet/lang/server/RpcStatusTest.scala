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
import wvlet.uni.test.UniTest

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

end RpcStatusTest
