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
package wvlet.lang.engine.catalog

import wvlet.lang.api.Span
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * A view: `query` runs wherever a query reads it, over the rows its tables have then. Its columns
  * are the ones it had when it was made
  *
  * @param query
  *   the view's query, with its models expanded and its tables named independently of the current
  *   database
  */
case class ViewSource(name: String, schema: Schema, query: Relation) extends TableSource:
  override def scan(spec: ScanSpec): Iterator[Batch] =
    throw StatusCode.UNEXPECTED_STATE.newException(s"View ${name} was read as a table")

object ViewSource:
  /** `r`, reading the query of each view of `catalog` in place of its name */
  def expand(r: Relation, catalog: EngineCatalog): Relation =
    if catalog.hasViews then
      expand(r, catalog, Nil)
    else
      r

  /**
    * As above, for the query of the views `path`, the innermost first
    *
    * @throws wvlet.lang.api.WvletLangException
    *   when a view reads itself
    */
  def expand(r: Relation, catalog: EngineCatalog, path: List[String]): Relation =
    replaceTables(r) { (name, fullName, span) =>
      def cyclic(v: String): Nothing =
        throw StatusCode.INVALID_ARGUMENT.newException(s"View ${v} reads itself")
      catalog
        .findView(name, fullName)
        .map { v =>
          val key = v.name.toLowerCase
          if path.contains(key) then
            cyclic(v.name)
          val names = v.schema.names
          val query = expand(v.query, catalog, key :: path)
          // Columns added to a table later don't appear in the view
          val columns =
            if names.exists(_.isEmpty) || names.map(_.toLowerCase).distinct.size < names.size then
              query
            else
              Project(
                query,
                names
                  .map(n => SingleColumn(NameExpr.EmptyName, DoubleQuotedIdentifier(n, span), span))
                  .toList,
                span
              )
          AliasedRelation(columns, NameExpr.fromString(name, span), None, span)
        }
    }

  /** `r`, naming each table by what `fullNameOf` returns for its name */
  def qualifyTables(r: Relation)(fullNameOf: String => String): Relation =
    replaceTables(r) { (name, fullName, span) =>
      val table = TableRef(DoubleQuotedIdentifier(fullNameOf(fullName), span), span)
      Some(AliasedRelation(table, NameExpr.fromString(name, span), None, span))
    }

  // Replaces the tables that `r` reads, subqueries included, but not the CTEs in scope
  private def replaceTables(r: Relation)(f: (String, String, Span) => Option[Relation]): Relation =
    def visit(p: LogicalPlan, ctes: Set[String]): LogicalPlan =
      def table(name: String, fullName: String): LogicalPlan =
        if ctes.contains(name.toLowerCase) then
          p
        else
          f(name, fullName, p.span).getOrElse(p)
      p match
        case w: WithQuery =>
          val (inScope, defs) =
            w.queryDefs
              .foldLeft((ctes, List.empty[AliasedRelation])) { case ((scope, done), d) =>
                val name = d.alias.leafName.toLowerCase
                val own  =
                  if w.isRecursive then
                    scope + name
                  else
                    scope
                (scope + name, visit(d, own).asInstanceOf[AliasedRelation] :: done)
              }
          w.copy(
            queryDefs = defs.reverse,
            queryBody = visit(w.queryBody, inScope).asInstanceOf[Relation]
          )
        case t: TableRef if t.pin.isEmpty =>
          table(t.name.leafName, t.name.fullName)
        case t: TableScan if t.pin.isEmpty =>
          table(t.name.name, t.name.fullName)
        case other =>
          other.mapChildrenOutermost(visit(_, ctes))
    visit(r, Set.empty).asInstanceOf[Relation]

  end replaceTables

end ViewSource
