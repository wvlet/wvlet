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
package wvlet.lang.server.state

import wvlet.lang.server.ServerMetrics
import wvlet.uni.http.HttpStatus
import wvlet.uni.http.Response
import wvlet.uni.http.RxHttpHandler
import wvlet.uni.log.LogSupport
import wvlet.uni.rx.Rx

import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock
import scala.util.control.NonFatal

/**
  * How a server lost its state
  *
  * @param needsRestart
  *   whether the state is still this server's, which reads it again when it starts. One that was
  *   taken over must not start again by itself, or it would take the state back
  */
case class StateLoss(reason: String, needsRestart: Boolean)

/**
  * Stops a server from answering once another one has its state. Refusing its writes isn't enough:
  * it would still accept a token that the new server revoked, and check an old policy.
  *
  * @param lookForLoss
  *   looks at the state now: how this server lost it, or None. Throws when it can't tell
  * @param onBroken
  *   called once when the server has to start again to go on
  * @param checkMillis
  *   how often to look, and how long a server that was taken over may still answer
  * @param graceMillis
  *   how long the server answers without knowing, such as while the object store can't be reached
  */
class StateOwnership(
    lookForLoss: () => Option[StateLoss],
    onBroken: String => Unit = _ => (),
    checkMillis: Long = StateOwnership.CheckMillis,
    graceMillis: Long = StateOwnership.GraceMillis,
    nanoTime: () => Long = () => System.nanoTime()
) extends AutoCloseable
    with LogSupport:
  import StateOwnership.*

  @volatile
  private var lost = Option.empty[StateLoss]

  // Before the last look that found the state in place was started
  @volatile
  private var ownedAt = nanoTime()

  // When the last look ended, whatever it found
  @volatile
  private var lookedAt = nanoTime()

  @volatile
  private var closed = false

  private val checking = ReentrantLock()

  private val watcher = Thread
    .ofVirtual()
    .name("wvlet-state-ownership")
    .unstarted { () =>
      try
        while !closed && lost.isEmpty do
          Thread.sleep(checkMillis)
          check()
      catch
        case _: InterruptedException =>
    }

  /** Looks once, and then every `checkMillis`. Returns how the state was lost already, if so */
  def start(): Option[StateLoss] =
    look()
    watcher.start()
    lost

  override def close(): Unit =
    closed = true
    watcher.interrupt()

  private def millisSince(t: Long): Long = (nanoTime() - t) / 1000000L
  private def ageMillis: Long            = millisSince(ownedAt)

  // Not for each request while the object store can't be reached
  private def isDue: Boolean =
    lost.isEmpty && ageMillis >= checkMillis && millisSince(lookedAt) >= checkMillis / 2

  private def check(): Unit =
    if checking.tryLock(WaitMillis, TimeUnit.MILLISECONDS) then
      try
        // Another thread may have looked while this one waited
        if isDue then
          look()
      finally checking.unlock()

  private def look(): Unit =
    val now = nanoTime()
    try
      lookForLoss() match
        case None =>
          ownedAt = now
        case Some(loss) =>
          lost = Some(loss)
          error(s"The server stops answering requests. ${loss.reason}")
          if loss.needsRestart then
            onBroken(loss.reason)
    catch
      case NonFatal(e) =>
        warn(s"Can't look whether the server still has its state: ${e.getMessage}")
    finally
      lookedAt = nanoTime()

  /** Why the server may not answer now, if so */
  def refusal(): Option[String] =
    // The watcher is late: the process was paused, or the object store is slow
    if isDue then
      check()
    lost.map(_.reason).orElse(Option.when(ageMillis > graceMillis)(Unreachable))

  /**
    * `handler`, which answers 503 while the server may not answer, also to readiness checks. The
    * liveness check goes through: a supervisor that restarts a server which was taken over would
    * make it take the state back
    */
  def guard(handler: RxHttpHandler): RxHttpHandler =
    request =>
      val refused =
        if request.path == ServerMetrics.HealthPath then
          None
        else
          refusal()
      refused match
        case Some(reason) =>
          Rx.single(
            Response(HttpStatus.ServiceUnavailable_503)
              .withTextContent(s"${reason}\n")
              .setHeader("Retry-After", "5")
          )
        case None =>
          handler.handle(request)

end StateOwnership

object StateOwnership:
  val CheckMillis: Long = 5_000L
  val GraceMillis: Long = 60_000L

  // How long a request waits for the look of another one
  private val WaitMillis = 2_000L

  val Unreachable: String =
    "The server can't reach its state on the object store, so it can't tell whether it still has it"

end StateOwnership
