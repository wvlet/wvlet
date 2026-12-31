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
package wvlet.lang.ui.server

import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar

/**
  * Runs the actions of what a view has open, one at a time. An outcome shows only on what it was
  * started from, not on what was opened since
  *
  * @param reload
  *   reads what an action may have changed
  */
private class ViewAction[S](
    selection: RxVar[S],
    isMounted: () => Boolean,
    errorMessage: Throwable => String
)(reload: => Unit):
  val busy: RxVar[Boolean] = Rx.variable(false)

  /** What came of the last action, an error on the left */
  val outcome: RxVar[Option[Either[String, String]]] = Rx.variable(None)

  def run[A](call: Rx[A])(done: A => Unit): Unit =
    if !busy.get then
      val from = selection.get
      busy    := true
      outcome := None
      call
        .map { r =>
          busy := false
          // The user may have opened another page, which must stay
          if isMounted() && selection.get == from then
            done(r)
          reload
        }
        .recover { case e: Throwable =>
          busy := false
          if selection.get == from then
            outcome := Some(Left(errorMessage(e)))
        }
        .run()

end ViewAction
