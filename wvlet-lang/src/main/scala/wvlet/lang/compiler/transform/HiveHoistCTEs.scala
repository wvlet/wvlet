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
package wvlet.lang.compiler.transform

import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.collection.mutable

/**
  * Moves the WITH clauses of a query to the top of its statement, as Hive rejects a WITH inside a
  * subquery. A CTE gets another name where its own already means another relation
  */
object HiveHoistCTEs:

  def hoist(r: Relation): Relation =
    var recursive = false
    var found     = false
    r.traverse { case w: WithQuery =>
      found = true
      recursive ||= w.isRecursive
    }
    if !found then
      r
    else
      val tables  = freeNames(r)
      val hoister = Hoister(tables)
      val body    = hoister.hoist(r, Map.empty).asInstanceOf[Relation]
      WithQuery(recursive, hoister.definitions, body, r.span)

  private val word = """\w+""".r

  private def key(n: NameExpr): String = n.leafName.toLowerCase

  /** A reference by a single name, which can mean a CTE */
  private def localName(t: TableRef): Option[Identifier] =
    t.name match
      case i: Identifier =>
        Some(i)
      case _ =>
        None

  /** The single names in `plan` that mean tables, not CTEs */
  private def freeNames(plan: LogicalPlan): Set[String] =
    val names                                         = Set.newBuilder[String]
    def loop(p: LogicalPlan, ctes: Set[String]): Unit =
      p match
        case w: WithQuery =>
          val all =
            w.queryDefs
              .foldLeft(ctes) { (scope, d) =>
                val self = scope + key(d.alias)
                loop(
                  d.child,
                  if w.isRecursive then
                    self
                  else
                    scope
                )
                self
              }
          loop(w.queryBody, all)
        case t: TableRef =>
          localName(t).map(key).filterNot(ctes.contains).foreach(names += _)
        case t: TableScan =>
          names += t.name.name.toLowerCase
        case r: RawSQL =>
          // Its text may name tables anywhere
          r.sqlExpr
            .traverseExpressions { case s: StringPart =>
              names ++= word.findAllIn(s.stringValue.toLowerCase).filterNot(ctes.contains)
            }
        case _ =>
          p.mapChildrenOutermost { c =>
            loop(c, ctes)
            c
          }
    loop(plan, Set.empty)
    names.result()

  end freeNames

  private class Hoister(tables: Set[String]):
    private val defs  = mutable.ListBuffer.empty[AliasedRelation]
    private val taken = mutable.Set.from(tables)

    def definitions: List[AliasedRelation] = defs.toList

    private def newName(alias: NameExpr): NameExpr =
      if taken.add(key(alias)) then
        alias
      else
        val name = Iterator
          .from(1)
          .map(i => s"${alias.leafName}_${i}")
          .find(n => taken.add(n.toLowerCase))
        NameExpr.fromString(name.get, alias.span)

    /** `plan` without WITH clauses, where `ctes` has the new names of the CTEs in scope */
    def hoist(plan: LogicalPlan, ctes: Map[String, NameExpr]): LogicalPlan =
      def renamed(t: TableRef): Option[TableRef] = localName(t)
        .flatMap(n => ctes.get(key(n)))
        .collect {
          case n: QualifiedName if key(n) != key(t.name) =>
            val ref = t.copy(name = n)
            ref.copyMetadataFrom(t)
            ref
        }
      plan match
        case w: WithQuery =>
          val all =
            w.queryDefs
              .foldLeft(ctes) { (scope, d) =>
                if w.isRecursive then
                  val self = scope + (key(d.alias) -> newName(d.alias))
                  define(d, self(key(d.alias)), hoist(d.child, self))
                  self
                else
                  // The CTEs inside come first
                  val child = hoist(d.child, scope)
                  val name  = newName(d.alias)
                  define(d, name, child)
                  scope + (key(d.alias) -> name)
              }
          hoist(w.queryBody, all)
        case a @ AliasedRelation(t: TableRef, _, _, _) =>
          renamed(t).map(ref => a.copy(child = ref)).getOrElse(a)
        case t: TableRef =>
          // The columns may be qualified by the name that the query wrote
          renamed(t).map(ref => AliasedRelation(ref, t.name, None, t.span)).getOrElse(t)
        case _ =>
          plan.mapChildrenOutermost(hoist(_, ctes))

    end hoist

    private def define(d: AliasedRelation, name: NameExpr, child: LogicalPlan): Unit =
      defs += d.copy(child = child.asInstanceOf[Relation], alias = name)

  end Hoister

end HiveHoistCTEs
