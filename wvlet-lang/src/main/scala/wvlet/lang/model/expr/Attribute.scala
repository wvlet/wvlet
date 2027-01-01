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
package wvlet.lang.model.expr

import wvlet.lang.model.DataType.EmbeddedRecordType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType
import wvlet.lang.compiler.Name
import wvlet.lang.api.LinePosition
import wvlet.lang.api.Span
import wvlet.lang.api.Span.NoSpan
import wvlet.uni.log.LogSupport

/**
  * Attribute is used for column names of relational table inputs and outputs
  */
trait Attribute extends LeafExpression with LogSupport:
  override def attributeName: String = nameExpr.leafName

  def nameExpr: NameExpr
  def fullName: String

  def typeDescription: String = dataTypeName

  def alias: Option[NameExpr] =
    this match
      case a: Alias =>
        Some(a.nameExpr)
      case _ =>
        None

  // def withDataType(newDataType: DataType): Attribute

  def withAlias(newAlias: NameExpr): Attribute = withAlias(Some(newAlias))

  def withAlias(newAlias: Option[NameExpr]): Attribute =
    newAlias match
      case None =>
        this
      case Some(alias) =>
        this match
          case a: Alias =>
            if nameExpr != alias then
              a.copy(nameExpr = alias)
            else
              a
          case other if other.nameExpr == alias =>
            // No need to have alias
            other
          case other =>
            Alias(alias, other, NoSpan)

end Attribute

/**
  * An attribute that produces a single column value with a given expression.
  *
  * @param expr
  * @param qualifier
  * @param nodeLocation
  */
case class SingleColumn(override val nameExpr: NameExpr, expr: Expression, span: Span)
    extends Attribute:
  override def fullName: String                   = nameExpr.fullName
  override protected def structuralType: DataType = expr.dataType

  override def children: Seq[Expression] = Seq(expr)

  override def toString = s"${fullName}:${dataTypeName} := ${expr}"

case class AllColumns(override val nameExpr: NameExpr, columns: Option[List[Attribute]], span: Span)
    extends Attribute
    with LogSupport:
  override def fullName: String = nameExpr.fullName

  override def children: Seq[Expression] =
    // AllColumns is a reference to the input attributes.
    // Return empty so as not to traverse children from here.
    Seq.empty

  override protected def structuralType: DataType = columns
    .map(cols =>
      EmbeddedRecordType(cols.map(x => NamedType(Name.termName(x.nameExpr.leafName), x.dataType)))
    )
    .getOrElse(DataType.UnknownType)

  override def toString =
    columns match
      case Some(attrs) if attrs.nonEmpty =>
        val inputs = attrs.map(a => s"${a.fullName}:${a.dataTypeName}").mkString(", ")
        s"AllColumns(${inputs})"
      case _ =>
        s"AllColumns(${fullName})"

  override lazy val resolved = columns.isDefined

end AllColumns

/**
  * `*` with star modifiers, for a column operator (add, exclude, rename, shift) that can't list its
  * input columns. Renders as `* exclude (a) replace (b + 1 as b) rename (c as d)` in SQL dialects
  * that support them
  *
  * @param operatorName
  *   the Wvlet operator that needs this, for error messages
  * @param sourceName
  *   the relation whose columns are unknown, for error messages
  */
case class AllColumnsWithModifiers(
    operatorName: String,
    sourceName: String,
    excludes: List[NameExpr],
    renames: List[Alias],
    span: Span,
    replaces: List[Attribute] = Nil
) extends Attribute:
  override def nameExpr: NameExpr = NameExpr.EmptyName
  override def fullName: String   = "*"

  override def children: Seq[Expression] = replaces

  override protected def structuralType: DataType = DataType.UnknownType

  override def toString: String =
    s"AllColumnsWithModifiers(exclude=${excludes.mkString(", ")}, rename=${renames.mkString(
        ", "
      )}, replace=${replaces.mkString(", ")})"

case class Alias(nameExpr: NameExpr, expr: Expression, span: Span) extends Attribute:
  override def fullName: String = nameExpr.fullName

  override def children: Seq[Expression] = Seq(expr)

  override def toString: String = s"<${fullName}> := ${expr}"

  override protected def structuralType: DataType = expr.dataType
