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
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.uni.http.Response
import wvlet.uni.http.ServiceException
import wvlet.uni.http.ServiceStatus

/** The status that an RPC method's error answers with */
object RpcStatus:
  /**
    * A refusal is the caller's error: as an internal one, clients would send the call again. A
    * failure of the server must stay an internal one, or a machine's runner would drop a result
    * that it should send again
    */
  def of(e: Throwable): ServiceStatus =
    e match
      case s: ServiceException =>
        s.status
      case w: WvletLangException =>
        w.statusCode match
          case StatusCode.INVALID_ARGUMENT =>
            ServiceStatus.INVALID_ARGUMENT_U2
          case StatusCode.NOT_IMPLEMENTED =>
            ServiceStatus.UNIMPLEMENTED_U8
          case StatusCode.PERMISSION_DENIED =>
            ServiceStatus.PERMISSION_DENIED_U14
          case StatusCode.RESOURCE_EXHAUSTED =>
            ServiceStatus.RESOURCE_EXHAUSTED_R0
          // User errors by their type, but of the server when an RPC method ends in them
          case StatusCode.UNEXPECTED_STATE | StatusCode.NON_RETRYABLE_INTERNAL_ERROR | StatusCode
                .QUERY_EXECUTION_FAILURE | StatusCode.COMMIT_CONFLICT =>
            ServiceStatus.INTERNAL_ERROR_I0
          case code =>
            ServiceStatus.fromHttpStatus(JsonHttpApi.httpStatusOf(code))
      case _ =>
        ServiceStatus.INTERNAL_ERROR_I0

  /** The answer of an RPC method that ended with `e` */
  def responseOf(e: Throwable): Response =
    e match
      case s: ServiceException =>
        // Its getMessage starts with the status
        s.copy(message = UrlRedaction.redact(s.message)).toResponse
      case _ =>
        of(e).newException(ErrorLog.messageOf(e), e).toResponse

end RpcStatus
