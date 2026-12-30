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
import wvlet.lang.compiler.ConnectorCatalogEntry
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.RelationType
import wvlet.lang.model.Type
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.Values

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
  * @param valRows
  *   The table vals whose rows are resolved, shared like the errors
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
    private val valRows: scala.collection.mutable.ListBuffer[TyperState.ValRows] =
      scala.collection.mutable.ListBuffer.empty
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

  /**
    * The rows of a table val with their queries resolved. Resolving them at each read would take
    * exponential time for vals that read each other
    */
  private[typer] def resolvedRowsOf(written: Values, catalog: Option[ConnectorCatalogEntry])(
      resolve: => Relation
  ): Relation = valRows
    .find(r => (r.written.rows eq written.rows) && r.catalog == catalog)
    .map(_.resolved)
    .getOrElse {
      val resolved = resolve
      valRows += TyperState.ValRows(written, catalog, resolved)
      resolved
    }

  /** Remember the place of a reference to a query file, which its plan replaces */
  private[typer] def addImportedQuery(at: Span): Unit = importedQueries += at

  private[typer] def isImportedQuery(at: Span): Boolean = importedQueries.contains(at)

  private[typer] def missingInFragments: List[MissingColumnCheck.InFragment] =
    fragmentColumns.toList

end TyperState

object TyperState:
  private[typer] case class ValRows(
      written: Values,
      catalog: Option[ConnectorCatalogEntry],
      resolved: Relation
  )

  /**
    * Empty typer state with no input type and no errors
    */
  def empty: TyperState = TyperState()
