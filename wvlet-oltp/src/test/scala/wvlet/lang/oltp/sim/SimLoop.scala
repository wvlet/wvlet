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
package wvlet.lang.oltp.sim

import scala.collection.mutable
import scala.util.Random

/** An invariant the simulation broke */
class SimViolation(msg: String) extends RuntimeException(msg)

/** The simulation's checks: a broken one ends the run with a [[SimViolation]] */
object SimCheck:
  def violation(msg: String): Nothing = throw SimViolation(msg)

  def expect(cond: Boolean, msg: => String): Unit =
    if !cond then
      violation(msg)

/**
  * The simulation's one thread: a queue of events ordered by simulated time (microseconds), then by
  * the order they were scheduled. Every random choice comes from [[rng]], so a seed replays the
  * same run. Each event's description goes into [[digest]], which two runs of a seed must agree on,
  * and the last ones are kept for a failure report.
  */
class SimLoop(seed: Long):
  val rng: Random = Random(seed)

  private case class Event(at: Long, seq: Long, what: String, run: () => Unit)

  private val queue = mutable
    .PriorityQueue
    .empty[Event](using Ordering.by[Event, (Long, Long)](e => (e.at, e.seq)).reverse)

  private var seq        = 0L
  private var hash       = 0xcbf29ce484222325L
  private val recent     = mutable.Queue.empty[String]
  private var steps      = 0L
  private var _now       = 0L
  private val keepRecent = 200

  /** Simulated time in microseconds */
  def now: Long = _now

  /** The number of events run so far */
  def eventCount: Long = steps

  /** Runs `f` after `delayMicros` of simulated time */
  def after(delayMicros: Long, what: String)(f: => Unit): Unit =
    seq += 1
    queue.enqueue(Event(_now + delayMicros.max(0L), seq, what, () => f))

  /** Adds a line to the history digest and the recent trace */
  def note(line: String): Unit =
    val s = s"${_now} ${line}"
    var i = 0
    while i < s.length do
      hash = (hash ^ s.charAt(i)) * 0x100000001b3L
      i += 1
    hash = (hash ^ '\n') * 0x100000001b3L
    recent.enqueue(s)
    if recent.size > keepRecent then
      recent.dequeue()

  /** Runs events until the queue is empty or the next one is after `untilMicros` */
  def runUntil(untilMicros: Long): Unit =
    while queue.nonEmpty && queue.head.at <= untilMicros do
      val e = queue.dequeue()
      _now = e.at
      steps += 1
      note(e.what)
      e.run()
    _now = _now.max(untilMicros)

  /** Runs events until `done` holds, or fails once simulated time passes `untilMicros` */
  def runUntil(untilMicros: Long, done: => Boolean): Boolean =
    while !done && queue.nonEmpty && queue.head.at <= untilMicros do
      val e = queue.dequeue()
      _now = e.at
      steps += 1
      note(e.what)
      e.run()
    done

  /** The digest of the history so far */
  def digest: Long = hash

  /** The last events, oldest first */
  def recentTrace: Seq[String] = recent.toSeq

end SimLoop

/**
  * A network of named endpoints over a [[SimLoop]]: each message is dropped at random or arrives
  * after a random delay, so messages reorder. A partition cuts an endpoint off until it heals; a
  * message is lost when the partition holds as it is sent or arrives.
  */
class SimNet(loop: SimLoop):
  var dropRate: Double     = 0.0
  var minDelayMicros: Long = 100
  var maxDelayMicros: Long = 2000
  private val isolated     = mutable.TreeSet.empty[String]

  def isIsolated(name: String): Boolean = isolated.contains(name)

  def isolate(name: String): Unit = isolated += name
  def heal(name: String): Unit    = isolated -= name
  def healAll(): Unit             = isolated.clear()

  private def cut(from: String, to: String): Boolean = isolated(from) || isolated(to)

  /** Sends a message from `from` to `to`; `deliver` runs on arrival */
  def send(from: String, to: String, what: String)(deliver: => Unit): Unit =
    if cut(from, to) || loop.rng.nextDouble() < dropRate then
      loop.note(s"drop ${from}->${to} ${what}")
    else
      val delay = minDelayMicros + loop.rng.nextLong(maxDelayMicros - minDelayMicros + 1)
      loop.after(delay, s"recv ${from}->${to} ${what}") {
        if cut(from, to) then
          loop.note(s"lost ${from}->${to} ${what}")
        else
          deliver
      }

end SimNet
