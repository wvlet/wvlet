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
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryHistory
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.engine.dispatch.DispatchOptions
import wvlet.lang.engine.dispatch.DispatchPolicy
import wvlet.lang.engine.dispatch.DispatchRequest
import wvlet.lang.engine.dispatch.EngineCandidate
import wvlet.lang.engine.distributed.ModeLearning
import wvlet.lang.runner.engine.WvletEngineSession

import scala.concurrent.duration.*

/**
  * Chooses the connector of a query from its past runs, among connectors that return the same rows
  *
  * @param origin
  *   where the query runs without a choice
  * @param targets
  *   the other connectors that may run it
  */
class EngineRouter(origin: ConnectorConfig, targets: Seq[ConnectorConfig]):
  import EngineRouter.*

  /** The connector to run on and why; None to stay on the origin */
  def choose(history: QueryHistory, now: Long): Option[(ConnectorConfig, String)] =
    val learning = learningOf(origin)
    if targets.isEmpty || history.runs.isEmpty || learning == ModeLearning.Off then
      None
    else
      val connectors = origin +: targets.filterNot(hasJustFailed(_, history, now))
      val candidates = connectors.flatMap(c => offeredBy(c, history).map(c -> _)).distinctBy(_._2)
      val ownEngines = enginesOf(origin)
      // The cluster and the server's process are one connector, whose mode selection chooses later
      val default =
        history
          .runs
          .filter(r => ownEngines.contains(r.engine))
          .maxByOption(_.number)
          .fold(ownEngines.head)(_.engine)
      val choice = DispatchPolicy(DispatchOptions(trials = learning == ModeLearning.Trials)).choose(
        DispatchRequest(
          default,
          candidates.map((_, e) => EngineCandidate(e)),
          history.features,
          history.runs,
          Nil,
          now,
          history.tried
        )
      )
      candidates.collectFirst {
        case (c, e) if e == choice.engine && c.name != origin.name =>
          c -> choice.explain
      }

  end choose

  /**
    * The engines of a connector that may be chosen. Its mode selection compares them with each
    * other, so one that never ran the query counts only while no other did, or after one gave up
    */
  private def offeredBy(c: ConnectorConfig, history: QueryHistory): Seq[QueryEngine] =
    val engines = enginesOf(c)
    val runs    = history.runs.filter(r => engines.contains(r.engine))
    val gaveUp  = Set(QueryOutcome.OUT_OF_MEMORY, QueryOutcome.TIMED_OUT)
    if runs.isEmpty || runs.exists(r => gaveUp.contains(r.outcome)) then
      engines
    else
      engines.filter(e => runs.exists(_.engine == e))

  /**
    * Whether the latest run on a connector failed there, but not for memory or time, which the
    * policy avoids by itself. Otherwise each run would fail there first
    */
  private def hasJustFailed(c: ConnectorConfig, history: QueryHistory, now: Long): Boolean =
    val engines = enginesOf(c)
    history
      .runs
      .filter(r => engines.contains(r.engine))
      .maxByOption(_.number)
      .exists(r => r.outcome == QueryOutcome.FAILED && now - r.endedAt < FailurePause.toMillis)

end EngineRouter

object EngineRouter:
  /** The property that says whether past runs move a connector's queries: on, off, or trials */
  val Learning = "engineLearning"

  /** How long a query stays off a connector where it failed */
  private val FailurePause = 1.day

  /** The engines that run the queries of a connector, as their usage names them */
  def enginesOf(c: ConnectorConfig): Seq[QueryEngine] =
    if WvletEngineSession.isInProcess(c) then
      Seq(QueryEngine.Local, QueryEngine.Cluster)
    else
      Seq(QueryEngine.sql(c.`type`, c.name))

  private[runner] def learningOf(c: ConnectorConfig): ModeLearning =
    c.properties
      .get(Learning)
      .fold(ModeLearning.On) { v =>
        ModeLearning
          .values
          .find(_.toString.equalsIgnoreCase(v.toString.trim))
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Invalid ${Learning} of connector ${c.name}: ${v} (use on, off, or trials)"
              )
          )
      }

end EngineRouter
