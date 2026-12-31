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

/**
  * Limits how many stage queries run at once, over the runs that share it. A stage holds a slot
  * while its query or a poll of its sensor runs, not while it sleeps or waits for activities
  */
trait StageSlots:
  /**
    * Waits for a free slot, and returns what gives it back. An interrupt ends the wait
    *
    * @param connector
    *   the connector the stage names with `in`; None for the flow's engine
    */
  def acquire(connector: Option[String]): AutoCloseable

object StageSlots:
  val unlimited: StageSlots = _ => () => ()

  /** How long one attempt of a stage has waited for a worker, slots, and other statements */
  private[runner] class Wait:
    private var ended = 0L
    private var since = Option.empty[Long]

    def isWaiting: Boolean = synchronized(since.isDefined)

    def millis: Long = synchronized {
      ended + since.map(System.currentTimeMillis() - _).getOrElse(0L)
    }

    def begin(): Unit = synchronized {
      since = Some(System.currentTimeMillis())
    }

    def end(): Unit = synchronized {
      ended = millis
      since = None
    }
