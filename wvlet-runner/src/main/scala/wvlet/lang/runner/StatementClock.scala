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
package wvlet.lang.runner

/** The time that a flow stage, or one statement of it, has run, which its limits bound */
private[runner] trait StatementClock:
  // Whether the statement holds a lock that it waited for. Only its thread reads this
  private var holdsLock = false

  /** Starts the time, unless it runs already */
  def start(): Unit

  /** Stops the time while the statement waits for others */
  def pause(): Unit

private[runner] object StatementClock:
  // Those of the statement, and of the stage around it
  private val current =
    new ThreadLocal[List[StatementClock]]:
      override def initialValue(): List[StatementClock] = Nil

  /** Runs `body` of this thread on `clock`, besides the clocks around it */
  def run[A](clock: StatementClock)(body: => A): A =
    val outer = current.get()
    current.set(clock :: outer)
    try body
    finally current.set(outer)

  /**
    * Runs `body` in the lock of `lock`. The wait for other statements doesn't count as time of this
    * one, whose time starts with the lock
    */
  def locked[A](lock: AnyRef)(body: => A): A =
    val clocks = current.get().filterNot(_.holdsLock)
    clocks.foreach(_.pause())
    lock.synchronized {
      clocks.foreach { clock =>
        clock.holdsLock = true
        clock.start()
      }
      try body
      finally clocks.foreach(_.holdsLock = false)
    }

end StatementClock
