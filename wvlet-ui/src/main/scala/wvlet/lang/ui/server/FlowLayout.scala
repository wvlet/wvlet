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
package wvlet.lang.ui.server

import wvlet.lang.api.v1.flow.FlowApi.FlowGraphFlow

/** A node of a flow lane: a table or model the flow reads, or one of its stages */
case class LaneNode(id: String, isSource: Boolean, column: Int, row: Int, isOutput: Boolean)

/** An edge of a flow lane: data read by a stage, or a control-only dependency */
case class LaneEdge(from: String, to: String, isControl: Boolean)

/**
  * The left-to-right layout of one flow: the tables and models it reads in the first column, then
  * each stage one column right of the furthest stage it waits for. Stages nothing else reads are
  * the flow's outputs
  */
case class FlowLayout(nodes: Seq[LaneNode], edges: Seq[LaneEdge]):
  def columns: Int = nodes.map(_.column + 1).maxOption.getOrElse(0)
  def rows: Int    = nodes.map(_.row + 1).maxOption.getOrElse(0)

object FlowLayout:

  def of(flow: FlowGraphFlow): FlowLayout =
    val stageNames = flow.stages.map(_.name).toSet
    val sources    = flow.stages.flatMap(_.inputs).filterNot(stageNames.contains).distinct
    val base       =
      if sources.nonEmpty then
        1
      else
        0
    val byName = flow.stages.map(s => s.name -> s).toMap

    // Depth of each stage, guarding against cycles (the compiler rejects them, but be safe)
    val depth = scala.collection.mutable.Map.empty[String, Int]
    def depthOf(name: String, visiting: Set[String]): Int = depth.getOrElse(
      name, {
        val ups = byName
          .get(name)
          .toSeq
          .flatMap(s => s.inputs ++ s.dependsOn)
          .filter(n => stageNames.contains(n) && !visiting.contains(n))
        val d = ups.map(u => depthOf(u, visiting + name) + 1).maxOption.getOrElse(base)
        depth(name) = d
        d
      }
    )
    flow.stages.foreach(s => depthOf(s.name, Set.empty))

    val edges =
      flow
        .stages
        .flatMap { s =>
          s.inputs.map(i => LaneEdge(i, s.name, isControl = false)) ++
            s.dependsOn
              .filterNot(s.inputs.contains)
              .filter(stageNames.contains)
              .map(d => LaneEdge(d, s.name, isControl = true))
        }
        .distinct
    val hasDownstream = edges.map(_.from).toSet

    val rowOf                  = scala.collection.mutable.Map.empty[Int, Int]
    def nextRow(col: Int): Int =
      val r = rowOf.getOrElse(col, 0)
      rowOf(col) = r + 1
      r

    val sourceNodes = sources.map(s => LaneNode(s, isSource = true, 0, nextRow(0), false))
    val stageNodes  = flow
      .stages
      .map { s =>
        val c = depth(s.name)
        LaneNode(s.name, isSource = false, c, nextRow(c), isOutput = !hasDownstream(s.name))
      }
    FlowLayout(sourceNodes ++ stageNodes, edges)

  end of

end FlowLayout
