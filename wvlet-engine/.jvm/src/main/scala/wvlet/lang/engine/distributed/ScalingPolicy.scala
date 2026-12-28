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
package wvlet.lang.engine.distributed

/**
  * What a cluster has to do, and the workers it has.
  *
  * @param slots
  *   the task slots that running queries can fill now ([[ClusterCoordinator.wantedSlots]])
  * @param slotsPerWorker
  *   the slots of a worker that the scaler starts
  * @param otherSlots
  *   the slots of the workers that others started
  * @param jobsWithoutWorker
  *   jobs that wait for a live worker
  * @param isShortOfMemory
  *   whether jobs wait for memory of the workers
  * @param live
  *   the workers of the scaler that take tasks
  */
final case class ScalingDemand(
    slots: Int = 0,
    slotsPerWorker: Int = 1,
    otherSlots: Int = 0,
    jobsWithoutWorker: Int = 0,
    isShortOfMemory: Boolean = false,
    live: Int = 0
)

/**
  * The needs of the last while that no later one exceeded, as (time, workers): each time is when
  * the need was last seen, and the first need is the highest
  */
final case class ScalingHistory(peaks: Vector[(Long, Int)] = Vector.empty)

/** What to do now: keep `recall` leaving workers, start `start` new ones, or let `retire` go */
final case class ScalingStep(recall: Int = 0, start: Int = 0, retire: Int = 0)

/**
  * How many workers a cluster should have, as a pure function of its work, its workers, and the
  * time. It grows at once, and shrinks to the highest need of the last `idleMillis`, so that short
  * gaps between queries stop and start nothing
  */
final case class ScalingPolicy(maxWorkers: Int, minWorkers: Int = 0, idleMillis: Long = 300_000):
  require(maxWorkers >= 1, s"A cluster needs at least one worker at its maximum: ${maxWorkers}")
  require(
    0 <= minWorkers && minWorkers <= maxWorkers,
    s"The minimum must be between 0 and ${maxWorkers}: ${minWorkers}"
  )

  require(idleMillis >= 0, s"The idle time must not be negative: ${idleMillis}")

  def withMaxWorkers(n: Int): ScalingPolicy   = copy(maxWorkers = n)
  def withMinWorkers(n: Int): ScalingPolicy   = copy(minWorkers = n)
  def withIdleMillis(ms: Long): ScalingPolicy = copy(idleMillis = ms)

  /** The workers that the work of this moment can use, before the limits */
  def needed(d: ScalingDemand): Int =
    val slots    = (d.slots - d.otherSlots).max(0)
    val byTasks  = (slots + d.slotsPerWorker - 1) / d.slotsPerWorker
    val byMemory =
      if d.isShortOfMemory then
        d.live + 1
      else
        0
    byTasks.max(byMemory).max(d.jobsWithoutWorker)

  /** The workers wanted at `now`, and the history to pass the next time */
  def decide(history: ScalingHistory, demand: ScalingDemand, now: Long): (Int, ScalingHistory) =
    val need  = needed(demand).min(maxWorkers)
    val peaks =
      history
        .peaks
        .dropWhile((at, _) => now - at >= idleMillis)
        .reverse
        .dropWhile((_, n) => n <= need)
        .reverse :+ (now -> need)
    (peaks.head._2.max(minWorkers), ScalingHistory(peaks))

  /** How to get to `wanted` workers. Leaving ones count against the maximum until they are gone */
  def step(wanted: Int, live: Int, starting: Int, leaving: Int): ScalingStep =
    val missing = wanted - live - starting
    if missing >= 0 then
      val recall = missing.min(leaving)
      val room   = maxWorkers - live - starting - leaving
      ScalingStep(recall = recall, start = (missing - recall).min(room).max(0))
    else
      // Starting ones may never join, so they replace no live one yet
      ScalingStep(retire = (live - wanted).max(0))

end ScalingPolicy
