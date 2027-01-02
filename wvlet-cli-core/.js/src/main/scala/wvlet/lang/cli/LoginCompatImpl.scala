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
package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.uni.rx.OnCompletion
import wvlet.uni.rx.OnFailure
import wvlet.uni.rx.OnNext
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxRunner

/**
  * Sign-in steps on Node.js. The CLI runs synchronously on the event loop, so only steps that
  * complete at once (a saved token that needs no refresh) can be awaited
  */
private[cli] trait LoginCompatImpl:
  def await[A](rx: Rx[A]): A =
    var result: Option[Either[Throwable, A]] = None
    RxRunner.runOnce(rx) {
      case OnNext(v) =>
        if result.isEmpty then
          result = Some(Right(v.asInstanceOf[A]))
      case OnFailure(e) =>
        if result.isEmpty then
          result = Some(Left(e))
      case OnCompletion =>
        if result.isEmpty then
          result = Some(Left(IllegalStateException("No result")))
    }
    result match
      case Some(r) =>
        r.fold(e => throw e, identity)
      case None =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            "The npm wvlet CLI can't refresh a sign-in; run `wvlet server login` with the JVM CLI again"
          )

  def canLogin: Boolean = false
