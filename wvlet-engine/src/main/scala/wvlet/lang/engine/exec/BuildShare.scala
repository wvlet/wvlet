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
package wvlet.lang.engine.exec

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/**
  * Join builds that tasks of one worker share: a build whose input is the same in every task (a
  * broadcast exchange read whole) is made by the first task to plan it, the leader, and the others
  * adopt its table instead of building their own ([[JoinBuild]]). Builds planned while
  * [[BuildShare.withCurrent]] runs take part; `owner` identifies the task whose leaders are dropped
  * by [[release]] once it ends. `adopted` counts the builds that took a leader's table; `pause`
  * waits briefly on a leader's monitor, held, for it to build (`wait` is JVM and Native only).
  */
final class BuildShare(val adopted: AtomicLong, val pause: AnyRef => Unit):
  private val leaders = ConcurrentHashMap[String, (JoinBuild, AnyRef)]()

  /** The leader of `key`: `b` itself when it is the first */
  private[exec] def leaderFor(key: String, b: JoinBuild, owner: AnyRef): JoinBuild =
    val prev = leaders.putIfAbsent(key, (b, owner))
    if prev == null then
      b
    else
      prev._1

  /** Whether `b` is still a leader: its task hasn't ended */
  private[exec] def holds(b: JoinBuild): Boolean = leaders.values().stream().anyMatch(_._1 eq b)

  /** Drop the leaders `owner` planned, so later tasks don't follow a finished task */
  def release(owner: AnyRef): Unit = leaders.values().removeIf(_._2 eq owner)

  /** The number of leaders held */
  def size: Int = leaders.size

end BuildShare

object BuildShare:
  private val current = ThreadLocal[(BuildShare, AnyRef)]()

  /** The share and owner builds planned on this thread take part in, or null */
  private[exec] def currentShare: (BuildShare, AnyRef) = current.get()

  /** Plan with `share` for the task `owner` */
  def withCurrent[A](share: BuildShare, owner: AnyRef)(body: => A): A =
    val prev = current.get()
    current.set((share, owner))
    try body
    finally current.set(prev)

end BuildShare
