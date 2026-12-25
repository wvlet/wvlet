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

import wvlet.lang.engine.runtime.RuntimePlan

/** A producer stage that a stage reads, and how */
final case class StageInput(stage: Int, mode: ExchangeMode)

/**
  * One stage of a distributed query: `plan` runs as `tasks` tasks, each over its slice of the scans
  * and its buckets of the `inputs` (leaves of `plan` that read an [[ExchangeInput]]), and writes
  * its rows into the buckets of `output`. `replayable` says that every attempt of a task makes the
  * same pages (`design/distributed.md`, Determinism). A `broadcastCandidate` is the build side of a
  * partitioned join that may switch to broadcast once its actual size is known
  * ([[Replanner.broadcastSwitch]]); a `verifyBroadcast` candidate is one the cut would have
  * broadcast from its estimate, switched when its actual size fits each worker's limit. A stage
  * merged into its consumer has no tasks
  */
final case class QueryStage(
    id: Int,
    plan: RuntimePlan,
    output: ExchangePartitioning,
    tasks: Int,
    inputs: IndexedSeq[StageInput],
    replayable: Boolean,
    broadcastCandidate: Boolean = false,
    verifyBroadcast: Boolean = false
):
  /** EXPLAIN lines of the stage */
  def explain: String =
    val out =
      output match
        case ExchangePartitioning.Hash(keys, buckets) =>
          s"hash(${keys.mkString(", ")}) into ${buckets} buckets"
        case ExchangePartitioning.Gather =>
          "gather"
        case ExchangePartitioning.Broadcast =>
          "broadcast"
        case r: ExchangePartitioning.Range =>
          s"range(${r.key}) into ${r.buckets} buckets"
    val flags =
      Seq(
        Option.when(replayable)(", replayable"),
        Option.when(broadcastCandidate && !verifyBroadcast)(", broadcast candidate"),
        Option.when(verifyBroadcast)(", verified broadcast")
      ).flatten.mkString
    val head =
      s"Stage ${id} [${tasks} task${
          if tasks == 1 then
            ""
          else
            "s"
        }, ${out}${flags}]"
    (head +: plan.explain.linesIterator.map(l => s"  ${l}").toSeq).mkString("\n")

end QueryStage

/**
  * The stages of a distributed query, producers before their consumers. The last stage is the root,
  * whose tasks' rows the coordinator gathers as the query result in task order
  */
final case class StagePlan(stages: IndexedSeq[QueryStage]):
  def root: QueryStage = stages.last

  /** The stages that read `stage`, and how: none for the root, several for a shared stage */
  def consumersOf(stage: Int): IndexedSeq[(QueryStage, ExchangeMode)] = stages.flatMap(s =>
    s.inputs.find(_.stage == stage).map(i => (s, i.mode))
  )

  /** The stage that reads `stage`, and how, when it is the only one */
  def consumerOf(stage: Int): Option[(QueryStage, ExchangeMode)] =
    consumersOf(stage) match
      case IndexedSeq(c) =>
        Some(c)
      case _ =>
        None

  def explain: String = stages.reverseIterator.map(_.explain).mkString("\n")

end StagePlan
