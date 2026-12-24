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
package wvlet.lang.model.plan

import wvlet.lang.api.SourceLocation
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.model.DataType.*
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.*

/**
  * A column that an operator reads
  *
  * @param relations
  *   the names that can qualify it, such as `t` of `t.id`. Nil if they aren't known, as after a
  *   projection
  * @param source
  *   the one of `relations` whose own column has its values. None for the key of a full join on a
  *   shared name, which takes them from both inputs
  * @param isMerged
  *   whether it is the key of a join on a shared name
  */
private[lang] case class InputColumn(
    name: String,
    relations: List[String],
    source: Option[String],
    isMerged: Boolean = false
):
  def hasName(n: String): Boolean    = name.equalsIgnoreCase(n)
  def isColumnOf(r: String): Boolean = relations.exists(_.equalsIgnoreCase(r))

/** Finds the columns that the items of `rename` and `shift` name: `id`, or `t.id` */
private[lang] object InputColumn:
  def apply(name: String): InputColumn                          = InputColumn(name, Nil)
  def apply(name: String, relations: List[String]): InputColumn = InputColumn(
    name,
    relations,
    relations.headOption
  )

  /** The columns of `r`, one for each field of its type */
  def of(r: Relation): List[InputColumn] =
    r match
      case j: Join =>
        val columns = List(j.left, j.right).flatMap(ofJoinInput)
        j.relationType match
          case ConcatType(_, _, Some(merged)) =>
            mergeKeys(columns, merged.map(_.name.name)) { sameNames =>
              j.joinType match
                case JoinType.FullOuterJoin =>
                  None
                case JoinType.RightOuterJoin =>
                  sameNames.last.source
                case _ =>
                  sameNames.head.source
            }
          case _ =>
            columns
      // Printed as a subquery, which hides the names inside
      case b: BracedRelation =>
        b.relationType.fields.map(f => InputColumn(f.name.name))
      case u: UnaryRelation if u.relationType eq u.child.relationType =>
        of(u.child)
      case _ =>
        ofType(r.relationType)

  private def ofJoinInput(r: Relation): List[InputColumn] =
    JoinInput.hiddenName(r) match
      case Some(name) =>
        r.relationType.fields.map(f => InputColumn(f.name.name, List(name.leafName)))
      case None =>
        of(r)

  private def ofType(t: RelationType): List[InputColumn] =
    t match
      case AliasedType(alias, base) =>
        base.fields.map(f => InputColumn(f.name.name, List(alias.name)))
      case ConcatType(_, inputs, merged) =>
        val columns = inputs.flatMap(ofType)
        merged.map(m => mergeKeys(columns, m.map(_.name.name))(_ => None)).getOrElse(columns)
      case _ =>
        val relation  = t.typeName.name
        val relations =
          if relation.isEmpty || RelationType.isGeneratedName(relation) then
            Nil
          else
            List(relation)
        t.fields.map(f => InputColumn(f.name.name, relations))

  /** The columns named `names` that a join on shared names makes of its inputs' columns */
  private def mergeKeys(columns: List[InputColumn], names: List[String])(
      sourceOf: List[InputColumn] => Option[String]
  ): List[InputColumn] = names
    .zipWithIndex
    .map { (n, i) =>
      val sameNames = columns.filter(_.hasName(n))
      if names.count(_.equalsIgnoreCase(n)) > 1 then
        sameNames.lift(names.take(i).count(_.equalsIgnoreCase(n))).getOrElse(InputColumn(n))
      else if sameNames.size > 1 then
        // A key of the join is a column of both inputs
        InputColumn(n, sameNames.flatMap(_.relations), sourceOf(sameNames), isMerged = true)
      else
        sameNames.headOption.getOrElse(InputColumn(n))
    }

  def qualifierOf(item: NameExpr): Option[String] =
    item match
      case DotRef(q: NameExpr, _, _, _) =>
        Some(q.leafName)
      case _ =>
        None

  /** The positions of the columns that `item` names: more than one if it is ambiguous */
  def positionsOf(item: NameExpr, columns: List[InputColumn]): List[Int] =
    val named = columns.zipWithIndex.filter(_._1.hasName(item.leafName))
    val found =
      qualifierOf(item) match
        case None =>
          named
        case Some(q) =>
          named.filter(_._1.isColumnOf(q)) match
            case Nil if named.size == 1 && named.head._1.relations.isEmpty =>
              named
            case qualified =>
              qualified
    found.map(_._2)

  /** Reject an item that names more than one column */
  def checkAmbiguity(
      items: List[NameExpr],
      columns: List[InputColumn],
      locationOf: Span => SourceLocation = _ => SourceLocation.NoSourceLocation
  ): Unit = items.foreach { item =>
    val found = positionsOf(item, columns)
    if found.size > 1 then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          ambiguous(qualifierOf(item), item.leafName, found.map(columns(_).relations.toSet)),
          locationOf(item.span)
        )
  }

  /** Reject a qualified name that is no column */
  def checkQualifiedNames(
      items: List[NameExpr],
      columns: List[InputColumn],
      locationOf: Span => SourceLocation = _ => SourceLocation.NoSourceLocation
  ): Unit = items
    .find(i => qualifierOf(i).isDefined && positionsOf(i, columns).isEmpty)
    .foreach { i =>
      val available = columns.map(_.name).filterNot(_.isEmpty).mkString(", ")
      throw StatusCode
        .COLUMN_NOT_FOUND
        .newException(
          s"Column not found: ${i.fullName} (available: ${available})",
          locationOf(i.span)
        )
    }

  /** The error of a name that columns of several inputs, given by their qualifiers, have */
  def ambiguous(qualifier: Option[String], name: String, inputs: Seq[Set[String]]): String =
    val ref  = s"${qualifier.map(q => s"${q}.").getOrElse("")}${name}"
    val refs = inputs.filter(_.nonEmpty).map(q => s"${q.min}.${name}").distinct
    val hint =
      if qualifier.isEmpty && refs.size == inputs.size then
        s". Qualify it: ${refs.mkString(" or ")}"
      else
        ". Give the inputs different names"
    s"Ambiguous column reference: ${ref}${hint}"

end InputColumn

/** The names that qualify the columns of a join input */
private[lang] object JoinInput:

  /**
    * The name that the columns of a join input keep in a flow query, `a` of
    * `from x as a where ...`, but lose in the subquery that the input is printed as
    */
  def hiddenName(x: Relation): Option[NameExpr] =
    // The operators that print a subquery without an alias
    def subqueryInput(r: Relation): Option[Relation] =
      r match
        case a: Agg if a.child.isPivot =>
          None
        case _: Filter | _: Sort | _: Limit | _: Offset | _: Dedup | _: Distinct | _: GroupBy |
            _: Selection =>
          r.children
            .collectFirst { case c: Relation =>
              c
            }
        case _ =>
          None

    @scala.annotation.tailrec
    def source(r: Relation): Option[NameExpr] =
      r match
        case a: AliasedRelation =>
          Some(a.alias)
        case t: TableRef =>
          Some(Expression.newIdentifier(t.name.leafName))
        case v: Values =>
          tableNameOf(v)
        case _ =>
          subqueryInput(r) match
            case Some(c) =>
              source(c)
            case None =>
              None

    subqueryInput(x).flatMap(source)
  end hiddenName

  /** The name that the columns of a join input `x` can be qualified with in SQL */
  def visibleName(x: Relation): Option[String] =
    val name =
      x match
        case a: AliasedRelation =>
          Some(a.alias)
        case t: TableRef =>
          Some(t.name)
        case t: TableScan =>
          Some(NameExpr.fromString(t.name.name))
        case v: Values =>
          tableNameOf(v)
        case _ =>
          hiddenName(x)
    name.map(_.leafName)

  /** The name of a table val, which its rows are printed with */
  def tableNameOf(v: Values): Option[NameExpr] =
    v.relationType match
      case s: SchemaType if s.isFullyNamed =>
        Some(NameExpr.fromString(s.typeName.name))
      case _ =>
        None

end JoinInput
