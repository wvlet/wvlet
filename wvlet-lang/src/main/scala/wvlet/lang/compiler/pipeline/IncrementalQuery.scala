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
package wvlet.lang.compiler.pipeline

import wvlet.lang.model.plan.*

import scala.collection.mutable

/**
  * The query of an incremental model as its refresh is planned: each CTE of a `with` clause takes
  * the place of the names that read it, so the delta rules see only tables (`cte_refresh_correct`
  * in the Lean model). A full build runs the query as written, and the fingerprint is of that one
  *
  * @param body
  *   The query without CTEs, or the query as written when `notInlined`
  * @param ctes
  *   The CTEs in the order they are defined
  * @param notInlined
  *   Why the CTEs can't be inlined, which rebuilds the model fully
  */
case class IncrementalQuery(
    body: Relation,
    ctes: List[IncrementalQuery.Cte] = Nil,
    notInlined: Option[String] = None
):
  /** The tables the query reads, or the reason it can't be maintained incrementally */
  def sources: Either[String, List[String]] =
    notInlined match
      case Some(reason) =>
        Left(reason)
      case None =>
        IncrementalSources
          .of(body)
          .left
          .map { reason =>
            val named = inCte(reason)(IncrementalSources.of(_).left.toOption)
            // The one time window of a CTE is a filter in each of its copies
            ctes.find(c => c.reads > 1 && ContextWindow.of(c.query).exists(_.nonEmpty)) match
              case Some(c) if ContextWindow.of(body) == Left(reason) =>
                s"${reason}, as the CTE ${c.name} is read ${c.reads} times"
              case _ =>
                named
          }

  /** The operator without a delta rule, with the CTE it is in, or None when all have one */
  def noDeltaRule: Option[String] = IncrementalDelta
    .noDeltaRule(body)
    .map { op =>
      // The last CTE may end in the query's aggregation, whose reasons an input doesn't have
      val named = inCte(op)(IncrementalDelta.noInputRule)
      if named == op then
        inCte(op)(IncrementalDelta.noDeltaRule)
      else
        named
    }

  // A CTE comes after those it reads, so the first one with the reason is where it is written
  private def inCte(reason: String)(reasonOf: Relation => Option[String]): String = ctes
    .find(c => c.reads > 0 && reasonOf(c.query).contains(reason))
    .map(c => s"${reason} in the CTE ${c.name}")
    .getOrElse(reason)

end IncrementalQuery

object IncrementalQuery:
  /**
    * @param query
    *   The definition, with the CTEs it reads inlined
    * @param reads
    *   How many times the query names the CTE
    */
  case class Cte(name: String, query: AliasedRelation, reads: Int)

  /** Each term of a delta runs every copy, and CTEs that read others twice double them */
  private val maxCopies = 100

  /** `query` with its CTEs inlined */
  def of(query: Relation): IncrementalQuery =
    val defined = List.newBuilder[String]
    query.traverse { case w: WithQuery =>
      defined ++= w.queryDefs.map(_.alias.leafName)
    }
    val names = defined.result()
    if names.isEmpty then
      IncrementalQuery(query)
    else
      Inliner(names).result(query)

  private class Inliner(names: List[String]):
    private val keys    = names.map(_.toLowerCase)
    private val defs    = List.newBuilder[(String, AliasedRelation)]
    private val reads   = mutable.Map.empty[String, Int]
    private val copies  = mutable.Map.empty[String, Int]
    private var copied  = 0
    private val reasons = List.newBuilder[String]

    // The engine keeps one scope for all CTEs of a query, so a name that could mean something else
    // there than in the scopes of the query isn't inlined
    names
      .zip(keys)
      .find((_, k) => keys.count(_ == k) > 1)
      .foreach((n, _) => reasons += s"defines the CTE ${n} more than once")

    def result(query: Relation): IncrementalQuery =
      val body = expand(query, Map.empty).asInstanceOf[Relation]
      reasons.result() match
        case Nil =>
          val ctes = defs.result().map((n, d) => Cte(n, d, reads.getOrElse(n.toLowerCase, 0)))
          IncrementalQuery(body, ctes)
        case first :: _ =>
          IncrementalQuery(query, notInlined = Some(first))

    private def expand(p: LogicalPlan, scope: Map[String, AliasedRelation]): LogicalPlan =
      p match
        case w: WithQuery =>
          val visible =
            w.queryDefs
              .foldLeft(scope) { (s, d) =>
                val name    = d.alias.leafName
                val before  = copied
                val inlined = expand(d, s).asInstanceOf[AliasedRelation]
                copies(name.toLowerCase) = copied - before + 1
                // A CTE may name more columns than it has, but a subquery may not
                if d.columnNames.exists(_.size > d.child.relationType.fields.size) then
                  reasons += s"names more columns than the CTE ${name} has"
                defs += name -> inlined
                s + (name.toLowerCase -> inlined)
              }
          expand(w.queryBody, visible)
        case r: Relation if WithQuery.nameReadBy(r).exists(keys.contains) =>
          read(r, WithQuery.nameReadBy(r).get, scope)
        case _ =>
          p.mapChildrenOutermost(expand(_, scope))

    private def read(r: Relation, key: String, scope: Map[String, AliasedRelation]): Relation =
      val name = names(keys.indexOf(key))
      scope.get(key) match
        case None =>
          reasons += s"reads ${name} where the CTE ${name} isn't defined"
          r
        case Some(_) if isPinned(r) =>
          reasons += s"reads the CTE ${name} at a version"
          r
        case Some(d) =>
          reads(key) = reads.getOrElse(key, 0) + 1
          copied += copies(key)
          if copied > maxCopies then
            reasons += s"reads the CTE ${name} too many times"
            r
          else
            // Each read has its own nodes, as planners keep what they know of a node by identity
            d.renewed(_ => false).asInstanceOf[Relation]

    private def isPinned(r: Relation): Boolean =
      r match
        case t: TableRef =>
          t.pin.nonEmpty
        case t: TableScan =>
          t.pin.nonEmpty
        case _ =>
          false

  end Inliner

end IncrementalQuery
