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
package wvlet.lang.runner.federation

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.PinnedModels
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.connector.DBConnector
import wvlet.lang.model.plan.CallTool
import wvlet.lang.model.plan.EmptyRelation
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.ModelScan
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.RunFlow
import wvlet.lang.model.plan.Values

/**
  * The data boundary: which rows a statement may write into another connector's queries, as inline
  * `VALUES`, temporary copies, or the join keys of a filter.
  * `formal/WvletFormal/Federation/Ship.lean` states the rule (`ships`).
  *
  *   - `values` of the query may go anywhere.
  *   - Rows of engine tables, imported databases, and files go only to a connector whose properties
  *     set `acceptLocalRows: true`.
  *   - Rows of another connector leave it only when its own properties set `shipRows: true`. Tables
  *     that a statement on DuckDB copies there need it only when that database is hosted elsewhere.
  */
class DataBoundary(connectors: Seq[ConnectorConfig]):
  import DataBoundary.*

  private def allows(connector: String, property: String): Boolean = connectors
    .find(_.name == connector)
    .flatMap(_.properties.get(property))
    .exists(_.toString.trim.equalsIgnoreCase("true"))

  /** Whether rows of `owner` may be written into the queries of connector `to` */
  def permits(owner: RowOwner, to: String): Boolean =
    owner match
      case RowOwner.Query =>
        true
      case RowOwner.Engine =>
        allows(to, AcceptLocalRows)
      case RowOwner.Connector(name) =>
        name == to || allows(name, ShipRows)
      case RowOwner.Unknown =>
        false

  /**
    * Whether every row `input` reads may be written into the queries of connector `to`. A leaf has
    * several owners when it is a pinned model that inputs of other sites were sent to
    */
  def permitsAll(input: LogicalPlan, to: String, ownersOf: Relation => List[RowOwner])(using
      Context
  ): Boolean = leaves(input).forall(ownersOf(_).forall(permits(_, to)))

  /**
    * Fails when one of the `tables`, named by connector and table, may not be copied into the
    * database of `to`, where the statement runs. To be called before the first copy. A database on
    * this machine takes every copy, and engines other than DuckDB take none
    */
  def checkCopies(tables: Iterable[(String, String)], to: DBConnector, toName: String): Unit =
    val kept = tables.find((from, _) => !permits(RowOwner.Connector(from), toName))
    if to.dbType == DBType.DuckDB && kept.isDefined && to.isHostedElsewhere then
      val (from, table) = kept.get
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${from}.${table} would be copied into the database of ${toName}, which is hosted " +
            s"elsewhere: set `${ShipRows}: true` in the properties of connector ${from} to allow it, " +
            "or run the query on the wvlet engine"
        )

  /** The local inputs of `plan` (engine tables, imported databases, files) kept from `to` */
  def localInputsKept(plan: LogicalPlan, to: String, ownersOf: Relation => List[RowOwner])(using
      Context
  ): List[Relation] =
    if allows(to, AcceptLocalRows) then
      Nil
    else
      leaves(plan).filter(ownersOf(_).contains(RowOwner.Engine))

end DataBoundary

object DataBoundary:
  /** The property of a connector that takes rows of the engine's tables and of files */
  val AcceptLocalRows = "acceptLocalRows"

  /** The property of a connector whose rows may be sent to other connectors */
  val ShipRows = "shipRows"

  /** Whose rows a leaf of a plan reads */
  enum RowOwner:
    /** `values` written in the query */
    case Query

    /** An engine table, an imported database, or a file */
    case Engine

    /** A table, raw SQL, or a pinned model of a profile connector */
    case Connector(name: String)

    /** Rows of a flow run, a tool call, or an input inlined before, which never leave */
    case Unknown

  /**
    * The owner of a leaf's rows by the leaf's kind; `connector` gives the profile connector it
    * reads, or None for the in-process engine. A leaf of an unlisted kind counts as the engine's
    */
  def ownerOf(r: Relation)(connector: Relation => Option[String]): RowOwner =
    r match
      case _: Values | _: EmptyRelation =>
        RowOwner.Query
      // Inlined rows were allowed to go to one connector, not to any other
      case _: RunFlow | _: CallTool | _: InlineRows =>
        RowOwner.Unknown
      case other =>
        connector(other).fold(RowOwner.Engine)(RowOwner.Connector(_))

  // The leaves a plan reads, subqueries included, with the bodies of models that run where their
  // tables are
  private def leaves(plan: LogicalPlan)(using context: Context): List[Relation] =
    val b = List.newBuilder[Relation]
    plan.traverse {
      case m: ModelScan if m.connector.isEmpty =>
        GenSQL.expand(m, context.withPinnedModels(PinnedModels.Kept())) match
          case same: ModelScan =>
            b += same
          case body =>
            b ++= leaves(body)
      case r: Relation if r.children.isEmpty =>
        b += r
    }
    b.result()

end DataBoundary
