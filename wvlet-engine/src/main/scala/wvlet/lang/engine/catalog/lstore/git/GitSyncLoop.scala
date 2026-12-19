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
package wvlet.lang.engine.catalog.lstore.git

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.SubscriptionRecord
import wvlet.lang.lstore.LogBranches
import wvlet.uni.log.LogSupport

/**
  * Repeats [[GitSync]] rounds, for `wvlet workspace sync --every` and `--follow`: a round every
  * `options.everyMillis` and, when following, also as soon as the workspace changes on main.
  * Following wakes on subscription [[GitSync.wakeName]] of the workspace, reading the log tail by
  * name between rounds, and advances it after each round to the version the round started from.
  *
  * A round that fails because git or the remote failed, or because the remote kept moving, is tried
  * again at the next tick; any other failure, such as merge conflicts, ends the loop.
  *
  * @param sleep
  *   Waits the given milliseconds
  */
class GitSyncLoop(
    warehouse: LogWarehouse,
    workspace: String,
    sync: GitSync,
    options: GitSyncLoop.Options,
    sleep: Long => Unit,
    clock: () => Long = () => System.currentTimeMillis()
) extends LogSupport:
  import GitSyncLoop.*

  private val main: LogWarehouse =
    val w = warehouse.sibling()
    if w.branch != LogBranches.Main then
      w.useBranch(LogBranches.Main)
    w

  private val wake = sync.wakeName

  // The subscription's latest record this loop read or put, so polls probe the next by name
  private var known: Option[(Long, SubscriptionRecord)] = None

  /**
    * Runs `rounds` rounds (forever by default), passing the result of each that didn't fail to
    * `onRound`
    */
  def run(onRound: GitSync.Result => Unit, rounds: Long = Long.MaxValue): Unit =
    if options.follow then
      watch()
    var n = 0L
    while n < rounds do
      val head = main.catalog.head
      roundOrRetry().foreach { r =>
        onRound(r)
        if options.follow then
          caughtUp(head)
      }
      n += 1
      if n < rounds then
        waitForNext()

  private def roundOrRetry(): Option[GitSync.Result] =
    try
      Some(sync.round())
    catch
      case e: WvletLangException if retried(e.statusCode) =>
        warn(s"Sync round failed, trying again in ${options.everyMillis / 1000}s: ${e.getMessage}")
        None

  // Waits until the next remote check is due, or, when following, the workspace changed
  private def waitForNext(): Unit =
    val due = clock() + options.everyMillis
    if !options.follow then
      sleep(options.everyMillis)
    else
      var woke = false
      while !woke && clock() < due do
        if changed() then
          woke = true
        else
          sleep((due - clock()).min(options.pollMillis).max(1L))

  // Reads the subscription, creating it at the head when it is missing or expired
  private def watch(): Unit =
    known =
      try
        Some(main.subscriptionPending(wake, workspace, None)._2)
      catch
        case e: WvletLangException
            if e.statusCode == StatusCode.SUBSCRIPTION_NOT_FOUND ||
              e.statusCode == StatusCode.SUBSCRIPTION_EXPIRED =>
          if e.statusCode == StatusCode.SUBSCRIPTION_EXPIRED then
            main.dropSubscription(wake)
          main.createSubscription(wake, Seq(workspace))
          Some(main.subscriptionPending(wake, workspace, None)._2)

  private def changed(): Boolean =
    try
      val (pending, latest) = main.subscriptionPending(wake, workspace, known)
      known = Some(latest)
      pending.isDefined
    catch
      case e: WvletLangException if e.statusCode == StatusCode.SUBSCRIPTION_EXPIRED =>
        watch()
        true

  private def caughtUp(version: Long): Unit = known.foreach { k =>
    if version > k._2.version then
      known = Some(main.advanceSubscriptionFrom(wake, version, k))
  }

end GitSyncLoop

object GitSyncLoop:
  /**
    * The settings of a loop
    *
    * @param everyMillis
    *   How often a round runs (when following, how often it checks the remote)
    * @param follow
    *   Whether a change of the workspace on main starts a round right away
    * @param pollMillis
    *   How often a follower reads the log tail
    */
  case class Options(
      everyMillis: Long = DefaultEveryMillis,
      follow: Boolean = false,
      pollMillis: Long = 1000L
  ):
    def withEveryMillis(millis: Long): Options = copy(everyMillis = millis)
    def withFollow(b: Boolean): Options        = copy(follow = b)
    def withPollMillis(millis: Long): Options  = copy(pollMillis = millis)

  /** The default of `--every`: one minute */
  val DefaultEveryMillis: Long = 60000L

  // Git and the remote can fail for a while; a remote that kept moving settles
  private def retried(code: StatusCode): Boolean =
    code == StatusCode.UNEXPECTED_STATE || code == StatusCode.COMMIT_CONFLICT

  private val ShortPattern = "([0-9]+)\\s*(ms|s|m|h|d)".r
  private val LongPattern  = "([0-9]+(?:\\.[0-9]+)?)\\s*([a-z]+)".r

  /**
    * The milliseconds of an `--every` value: `30s`, `5m`, `1h`, `1d`, `500ms`, or `30 seconds`, `5
    * minutes`, `2 hours`, `1 day`
    */
  def parseEvery(text: String): Long =
    def invalid = StatusCode
      .INVALID_ARGUMENT
      .newException(
        s"Invalid --every: '${text}': use a positive duration such as 30s, 5m, 1h, or 2 hours"
      )
    val millis =
      text.trim.toLowerCase match
        case ShortPattern(n, unit) =>
          n.toLong * (
            unit match
              case "ms" =>
                1L
              case "s" =>
                1000L
              case "m" =>
                60000L
              case "h" =>
                3600000L
              case _ =>
                86400000L
          )
        case LongPattern(n, unit) =>
          val per =
            unit.stripSuffix("s") match
              case "millisecond" =>
                1.0
              case "second" =>
                1000.0
              case "minute" =>
                60000.0
              case "hour" =>
                3600000.0
              case "day" =>
                86400000.0
              case _ =>
                throw invalid
          (n.toDouble * per).toLong
        case _ =>
          throw invalid
    if millis <= 0 then
      throw invalid
    millis

  end parseEvery

end GitSyncLoop
