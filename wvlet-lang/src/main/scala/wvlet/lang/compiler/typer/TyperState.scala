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
package wvlet.lang.compiler.typer

import wvlet.lang.api.Span
import wvlet.lang.compiler.Symbol
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.RelationType
import wvlet.lang.model.Type
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.Identifier

/**
  * TyperState encapsulates typing-specific state that is carried through the typing phase. This
  * follows Scala 3's pattern of embedding typer state within Context.
  *
  * @param inputType
  *   The input relation type for typing expressions (e.g., columns available in scope)
  * @param errors
  *   Accumulated typing errors
  * @param fragmentColumns
  *   Columns missing where a fragment is applied, shared like the errors
  * @param importedQueries
  *   Places of references to query files, shared like the errors
  * @param activeFunctions
  *   The defs whose body has the query being typed, innermost first
  * @param origins
  *   The defs that a name was inlined from, shared like the errors
  */
case class TyperState(
    inputType: RelationType = EmptyRelationType,
    private val errors: scala.collection.mutable.ListBuffer[TyperError] =
      scala.collection.mutable.ListBuffer.empty,
    private val fragmentColumns: scala.collection.mutable.ListBuffer[
      MissingColumnCheck.InFragment
    ] = scala.collection.mutable.ListBuffer.empty,
    private val importedQueries: scala.collection.mutable.Set[Span] =
      scala.collection.mutable.Set.empty,
    activeFunctions: List[Symbol] = Nil,
    private val origins: java.util.IdentityHashMap[Identifier, List[Symbol]] = java
      .util
      .IdentityHashMap()
):

  /**
    * Set the input relation type for typing expressions
    */
  def withInputType(tpe: RelationType): TyperState = copy(inputType = tpe)

  /**
    * Set the input type from a generic Type
    */
  def withInputType(tpe: Type): TyperState =
    tpe match
      case rt: RelationType =>
        withInputType(rt)
      case _ =>
        this

  /**
    * Report a typing error. The error buffer is mutable and shared across the states derived from
    * this one (following the reporter of Scala 3's TyperState), so errors reported deep inside
    * typing rules surface at the compilation unit level. Repeated typing rounds report the same
    * error again, so duplicates are dropped
    */
  def addError(err: TyperError): Unit =
    if !errors.exists(e => e.span == err.span && e.message == err.message) then
      errors += err

  /**
    * Check if there are any typing errors
    */
  def hasErrors: Boolean = errors.nonEmpty

  /**
    * Get errors in order they were added
    */
  def errorsInOrder: List[TyperError] = errors.toList

  private[typer] def addMissingInFragment(m: MissingColumnCheck.InFragment): Unit =
    if !fragmentColumns.exists(x => x.at.span == m.at.span && x.column.isSameAs(m.column)) then
      fragmentColumns += m

  /** Remember the place of a reference to a query file, which its plan replaces */
  private[typer] def addImportedQuery(at: Span): Unit = importedQueries += at

  private[typer] def isImportedQuery(at: Span): Boolean = importedQueries.contains(at)

  /** Remember that the names in `e`, and in its queries, come from the defs of `path` */
  private[typer] def addOrigins(e: Expression, path: List[Symbol]): Unit =
    def add(x: Expression): Unit = x.traverseExpressions { case i: Identifier =>
      origins.putIfAbsent(i, path)
    }
    add(e)
    e.mapOutermostPlans { plan =>
      plan.traverse { case p =>
        p.childExpressions.foreach(add)
      }
      plan
    }

  /** The defs that a name was inlined from, innermost first, if it is known */
  private[typer] def originOf(id: Identifier): Option[List[Symbol]] = Option(origins.get(id))

  private[typer] def missingInFragments: List[MissingColumnCheck.InFragment] =
    fragmentColumns.toList

end TyperState

object TyperState:
  /**
    * Empty typer state with no input type and no errors
    */
  def empty: TyperState = TyperState()
