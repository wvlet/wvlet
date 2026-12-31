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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode

private[lstore] object CommitterCompat:
  // JS has one thread, so the submitting caller always writes its own batch before it waits
  def newSignal(): CommitSignal =
    new CommitSignal:
      private var fired          = false
      override def fire(): Unit  = fired = true
      override def await(): Unit =
        if !fired then
          throw StatusCode.UNEXPECTED_STATE.newException("A commit result is missing")

  // One thread can't wait for another committer; JS commits go straight on
  def sleep(millis: Long): Unit = ()

  def clearInterrupt(): Boolean = false
  def interrupt(): Unit         = ()
