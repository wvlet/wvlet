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

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.FlowSymbolInfo
import wvlet.lang.compiler.transform.FlowCheck
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.runner.FlowLowering.LoweredStage

/** Finds the mistakes of a flow that would end its run midway, before its first stage */
private[runner] object FlowPreflight:

  /** The flows that the stages jump to (`-> Flow`), by name */
  def jumpTargetsOf(stages: List[LoweredStage])(using ctx: Context): Map[String, FlowDef] =
    stages
      .flatMap(_.jumpTargets)
      .distinct
      .map { name =>
        ctx.findTermSymbolByName(name).map(_.tree) match
          case Some(f: FlowDef) =>
            name -> f
          case _ =>
            throw StatusCode
              .FLOW_NOT_FOUND
              .newException(s"Flow '${name}' referenced by a -> jump is not found")
      }
      .toMap

  /** A delivery to a misspelled activation target would never arrive */
  def checkActivationTargets(flows: List[FlowDef], sinks: List[ActivationSink])(using
      ctx: Context
  ): Unit =
    val targets = sinks.map(_.name).toSet
    flows.foreach { f =>
      val definingUnit =
        f.symbol.symbolInfo match
          case i: FlowSymbolInfo =>
            i.compilationUnit
          case _ =>
            ctx.compilationUnit
      FlowCheck.checkActivationTargets(f, targets)(using ctx.withCompilationUnit(definingUnit))
    }

  /** The sink of a target that [[checkActivationTargets]] let through */
  def sinkOf(target: String, sinks: List[ActivationSink]): ActivationSink = sinks
    .find(_.name == target)
    .getOrElse(
      throw StatusCode.UNEXPECTED_STATE.newException(s"Activation target '${target}' has no sink")
    )

  /**
    * Run tables live on the engine of the stage that produced them, so a stage can only read the
    * stages of its own engine
    */
  def checkStageEngines(stages: List[LoweredStage], engineNameOf: LoweredStage => String): Unit =
    val engineOfStage = stages.map(ls => ls.name -> engineNameOf(ls)).toMap
    stages.foreach { ls =>
      val engine = engineNameOf(ls)
      ls.stage
        .inputRefs
        .map(_.fullName)
        .foreach { upstream =>
          engineOfStage
            .get(upstream)
            .filter(_ != engine)
            .foreach { upstreamEngine =>
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(
                  s"Stage ${ls.name} runs on '${engine}' but reads stage ${upstream} " +
                    s"materialized on '${upstreamEngine}'. Stages reading another stage's output " +
                    "must run on the same engine"
                )
            }
        }
    }

end FlowPreflight
