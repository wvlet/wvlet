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
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Context
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.DataType
import wvlet.lang.model.Type
import wvlet.lang.model.plan.SetOperation

object TyperError:
  /**
    * Severity of a typing diagnostic. Warnings are reported to the user but never fail the
    * compilation, even with failOnTypeErrors (--strict)
    */
  enum Severity:
    case Warning,
      Error

  /** For what a query may still run with: a warning, and an error with --strict */
  def severityByOption(using ctx: Context): Severity =
    if ctx.global.compilerOptions.failOnTypeErrors then
      Severity.Error
    else
      Severity.Warning

/**
  * Base trait for typing errors
  */
sealed trait TyperError:
  def message: String
  def span: Span
  def severity: TyperError.Severity                      = TyperError.Severity.Error
  def statusCode: StatusCode                             = StatusCode.TYPE_ERROR
  def sourceLocation(using ctx: Context): SourceLocation = ctx.sourceLocationAt(span)

  /** Whether no engine can run the query, so that it fails to compile also without --strict */
  def isFatal: Boolean = false

/**
  * Error for a column that the input of an operator doesn't have
  *
  * @param available
  *   the columns that the input has
  * @param appliedFragment
  *   the name of the fragment that reads the column, and where the query applies it
  * @param location
  *   the place of the column, which can be in another file than the query
  * @param span
  *   the span to mark in the file of the query
  */
case class ColumnNotFound(
    name: String,
    available: List[String],
    appliedFragment: Option[(String, SourceLocation)],
    location: SourceLocation,
    span: Span,
    override val severity: TyperError.Severity
) extends TyperError:
  override def statusCode: StatusCode = StatusCode.COLUMN_NOT_FOUND

  override def sourceLocation(using ctx: Context): SourceLocation =
    if location == SourceLocation.NoSourceLocation then
      super.sourceLocation
    else
      location

  def message: String =
    val shown   = available.take(ColumnNotFound.maxShownColumns)
    val more    = available.size - shown.size
    val columns =
      shown.mkString(", ") + (
        if more > 0 then
          s", and ${more} more"
        else
          ""
      )
    val fragment = appliedFragment
      .map((f, at) => s" in '${f}' applied at ${at.locationString}")
      .getOrElse("")
    s"Column not found: ${name}${fragment} (available: ${columns})"

end ColumnNotFound

object ColumnNotFound:
  private inline val maxShownColumns = 20

/** Error for a name that several grouping keys of the input have, such as `id` of `a.id, b.id` */
case class AmbiguousKeyName(key: DataType.SharedKeyName, location: SourceLocation, span: Span)
    extends TyperError:
  override def statusCode: StatusCode = StatusCode.INVALID_ARGUMENT

  override def sourceLocation(using ctx: Context): SourceLocation =
    if location == SourceLocation.NoSourceLocation then
      super.sourceLocation
    else
      location

  override def isFatal: Boolean = true

  def message: String =
    s"Ambiguous column reference: ${key.name}. " +
      s"Name the grouping keys: group by ${key.suggestion}"

/**
  * Error for a set operation, such as `concat`, over queries of different numbers of columns
  */
case class ColumnCountMismatch(
    operator: String,
    left: Int,
    right: Int,
    location: SourceLocation,
    span: Span
) extends TyperError:
  override def sourceLocation(using ctx: Context): SourceLocation =
    if location == SourceLocation.NoSourceLocation then
      super.sourceLocation
    else
      location

  override def isFatal: Boolean = true

  def message: String = SetOperation.columnCountMismatch(operator, left, right)

/**
  * Error for an argument that can't be of the type its parameter is declared with
  *
  * @param target
  *   the name of the def or model
  */
case class ArgumentTypeMismatch(
    target: String,
    param: String,
    expected: DataType,
    actual: DataType,
    location: SourceLocation,
    span: Span,
    override val severity: TyperError.Severity
) extends TyperError:
  override def sourceLocation(using ctx: Context): SourceLocation =
    if location == SourceLocation.NoSourceLocation then
      super.sourceLocation
    else
      location

  def message: String =
    val (declared, found) = (DataType.declarationOf(expected), DataType.declarationOf(actual))
    s"Type mismatch: parameter '${param}' of '${target}' is ${declared}, got ${found}"

/**
  * Error for type mismatches
  */
case class TypeMismatch(expected: Type, actual: Type, expr: Expression) extends TyperError:
  def message: String = s"Type mismatch: expected $expected, got $actual"
  def span: Span      = expr.span

/**
  * Error for unresolved table references
  */
case class UnresolvedTable(name: String, span: Span) extends TyperError:
  def message: String = s"Unresolved table: $name"

/**
  * Error for invalid filter conditions
  */
case class InvalidFilterCondition(actualType: Type, expr: Expression) extends TyperError:
  def message: String = s"Filter condition must be boolean, got: $actualType"
  def span: Span      = expr.span

/**
  * Generic typing error
  */
case class GenericTyperError(message: String, span: Span) extends TyperError

/**
  * Warning for a type name defined more than once with conflicting table bindings, e.g., `type
  * orders in mydb.sales` and `type orders in mydb.marketing` generated into different files by
  * `wvlet catalog import`. Name lookup silently resolves through only one of the definitions (in
  * file-name order), so the shadowed binding never matches (#93)
  *
  * @param thisBinding
  *   the `catalog.schema` binding of the definition receiving this warning; None when the
  *   definition has no table binding
  * @param otherBinding
  *   the `catalog.schema` binding of the conflicting definition; None when it has no table binding
  * @param otherLocation
  *   the location of the conflicting definition, precomputed from its own source file (the
  *   ctx-based sourceLocation of this trait can only reach the current unit's file)
  * @param winnerFileName
  *   the file whose definition name lookup actually uses (file-name sort order); may be either side
  * @param span
  *   the span of the type definition in the unit receiving the warning
  */
/**
  * Deprecation warning for table shapes declared with the `type` keyword (#1998). A `type` whose
  * body carries columns and resolves a table reference declares a stored relation, whose canonical
  * spelling is `table <name> [in <catalog>.<schema>] = {...}`; `type` remains for method interfaces
  * and aliases
  *
  * @param binding
  *   the `catalog.schema` binding of the definition, when it carries one
  * @param span
  *   the span of the table reference that resolved through the `type` definition
  */
/**
  * Deprecation warning for method interfaces declared with the `type` keyword (#2001). A `type`
  * whose body carries only `def` members declares a method interface, whose canonical spelling is
  * `trait <name> = {...}`; `type` remains for aliases
  *
  * @param span
  *   the span of the `type` definition
  */
case class MethodInterfaceDeclaredAsType(typeName: String, span: Span) extends TyperError:
  override def severity: TyperError.Severity = TyperError.Severity.Warning

  def message: String =
    s"Method interface '${typeName}' is declared with 'type'. Declare method interfaces as " +
      s"'trait ${typeName} = {...}'; def-only 'type' declarations will be removed in a " +
      s"future release"

case class TableShapeDeclaredAsType(typeName: String, binding: Option[String], span: Span)
    extends TyperError:
  override def severity: TyperError.Severity = TyperError.Severity.Warning

  def message: String =
    val inClause = binding.map(b => s" in ${b}").getOrElse("")
    s"Table shape '${typeName}' is declared with 'type'. Declare stored relations as " +
      s"'table ${typeName}${inClause} = {...}'; relation-shaped 'type' declarations " +
      s"will be removed in a future release"

/**
  * Warning for a `drop table`, `reshape`, or `truncate` target that neither the imported static
  * catalog (`table ... in <catalog>.<schema>` declarations from `wvlet catalog import`) nor a live
  * catalog knows (#1999). A warning rather than an error because the imported snapshot may be stale
  * — the table may have been created after the import
  *
  * @param span
  *   the span of the statement's table reference
  */
case class UnknownStaticCatalogTarget(statement: String, tableName: String, span: Span)
    extends TyperError:
  override def severity: TyperError.Severity = TyperError.Severity.Warning

  def message: String =
    s"Table '${tableName}' targeted by '${statement}' is not in the imported catalog. " +
      s"If the table exists, refresh the snapshot with 'wvlet catalog import'"

case class DuplicateTypeDefinition(
    typeName: String,
    thisBinding: Option[String],
    otherBinding: Option[String],
    otherLocation: SourceLocation,
    winnerFileName: String,
    span: Span
) extends TyperError:
  override def severity: TyperError.Severity = TyperError.Severity.Warning

  private def bindingLabel(binding: Option[String]): String = binding
    .map(b => s"bound to ${b}")
    .getOrElse("no table binding")

  def message: String =
    s"Duplicate type definition '${typeName}' (${bindingLabel(
        thisBinding
      )}): also defined at ${otherLocation.locationString} (${bindingLabel(
        otherBinding
      )}). Only the definition in ${winnerFileName} is used for name lookup."
