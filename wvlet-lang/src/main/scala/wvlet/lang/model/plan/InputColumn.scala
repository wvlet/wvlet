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
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.model.DataType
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

  /** The columns of an input of a join, with the names that qualify them there */
  def ofJoinInput(r: Relation): List[InputColumn] =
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

  /** The [[hiddenName]] of a join input, unless it is one of the other inputs' `names` */
  def addedName(x: Relation, names: Set[String]): Option[NameExpr] = hiddenName(x).filterNot(n =>
    names.contains(n.leafName.toLowerCase)
  )

  /**
    * `j` with the [[addedName]] of each input as its alias
    *
    * @param outerNames
    *   the names, in lower case, of the inputs that `j` itself is joined to
    */
  def withHiddenNames(j: Join, outerNames: Set[String] = Set.empty): Join =
    def input(side: Relation, other: Relation): Relation =
      val names = outerNames ++ SqlGenerator.namesIn(other)
      side match
        case nested: Join =>
          withHiddenNames(nested, names)
        case _ =>
          addedName(side, names).fold(side)(n => AliasedRelation(side, n, None, side.span))
    val left  = input(j.left, j.right)
    val right = input(j.right, j.left)
    if (left eq j.left) && (right eq j.right) then
      j
    else
      j.copy(left = left, right = right)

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

/**
  * A row of the joined relations below a `group by`: a struct per input, and the columns that
  * operators after the join added, next to them
  */
private[lang] case class JoinRow(inputs: List[JoinRow.Input], columns: List[JoinRow.Column]):
  def columnsOf(input: JoinRow.Input): List[JoinRow.Column] = columns.filter(
    _.input.contains(input.name)
  )

  def added: List[JoinRow.Column] = columns.filter(_.input.isEmpty)

  /** The names of the fields of the row: those of the inputs, and of the added columns */
  def fieldNames: List[String] = inputs.map(_.name) ++ added.map(_.name)

  def relationType: RelationType =
    def schema(name: String, fields: List[NamedType]) = SchemaType(
      None,
      Name.typeName(name),
      fields
    )
    schema(
      RelationType.newRelationTypeName,
      inputs.map(i =>
        NamedType(
          Name.termName(i.name),
          schema(i.name, columnsOf(i).map(c => NamedType(Name.termName(c.name), c.dataType)))
        )
      ) ++ added.map(c => NamedType(Name.termName(c.name), c.dataType))
    )

end JoinRow

private[lang] object JoinRow:
  /**
    * @param name
    *   the name that the columns of the input are qualified with
    */
  case class Input(name: String, relationType: RelationType)

  /**
    * @param input
    *   the input of the join it is a column of. None if an operator after the join added it
    * @param source
    *   its name in that input
    */
  case class Column(input: Option[String], name: String, source: String, dataType: DataType)

  /** The rows of `r`, if they are those of a join, possibly filtered or with edited columns */
  def of(r: Relation): Option[JoinRow] =
    r match
      case j: Join =>
        val inputs = inputsOf(j)
        Some(
          JoinRow(
            inputs,
            inputs.flatMap(i =>
              i.relationType
                .fields
                .filterNot(f => FileScan.isText(f.name.name))
                .map(f => Column(Some(i.name), f.name.name, f.name.name, f.dataType))
            )
          )
        )
      case _: Distinct | _: Qualify | _: Query =>
        None
      case a: AddColumnsToRelation =>
        of(a.child).map(added(_, a.child, a.newColumns))
      case p: PrependColumnsToRelation =>
        of(p.child).map(added(_, p.child, p.newColumns))
      case e: ExcludeColumnsFromRelation =>
        of(e.child).map(row => row.copy(columns = e.keep(row.columns)(_.name)))
      case m: ShiftColumns =>
        of(m.child).map(row =>
          row.copy(columns = m.shift(inputColumns(row.columns)).map(row.columns(_)))
        )
      case n: RenameColumnsFromRelation =>
        of(n.child).map { row =>
          val names = n.newNames(inputColumns(row.columns))
          row.copy(columns =
            row
              .columns
              .zipWithIndex
              .map((c, i) => names.get(i).fold(c)(to => c.copy(name = to.leafName)))
          )
        }
      case _: Filter | _: Sort | _: Limit | _: Offset =>
        r.children
          .collectFirst { case c: Relation =>
            c
          }
          .flatMap(of)
      case _ =>
        None

  private def inputColumns(columns: List[Column]): List[InputColumn] = columns.map(c =>
    InputColumn(c.name, c.input.toList)
  )

  private def added(row: JoinRow, child: Relation, newColumns: List[Attribute]): JoinRow =
    val input = child.relationType
    val names = newColumns.map(c => Project.columnName(c, input))
    val kept  = row
      .columns
      .filterNot(c =>
        names.exists(n => !AddedColumns.isPlaceholder(n) && n.equalsIgnoreCase(c.name))
      )
    row.copy(columns = kept ++ names.zip(newColumns).map((n, c) => Column(None, n, n, c.dataType)))

  /** The inputs of a join, with a name by position for one that has none */
  private def inputsOf(j: Join): List[Input] =
    val inputs = List.newBuilder[Input]
    mapInputs(j) { (r, position) =>
      inputs += Input(JoinInput.visibleName(r).getOrElse(nameAt(position)), r.relationType)
      r
    }
    inputs.result()

  /** The join `r`, possibly filtered, with an alias for each input that has no name */
  def withNamedInputs(r: Relation): Relation =
    mapInputs(r) { (in, position) =>
      if JoinInput.visibleName(in).isDefined then
        in
      else
        AliasedRelation(in, NameExpr.fromString(nameAt(position)), None, in.span)
    }

  private def nameAt(position: Int): String = s"input${position}"

  private def mapInputs(r: Relation)(f: (Relation, Int) => Relation): Relation =
    var position                     = 0
    def input(r: Relation): Relation =
      if isJoin(r) then
        go(r)
      else
        position += 1
        f(r, position)
    def go(r: Relation): Relation =
      r match
        case f: Filter =>
          f.copy(child = go(f.child))
        case j: Join =>
          val left = input(j.left)
          j.copy(left = left, right = input(j.right))
        case _ =>
          r
    go(r)

  /** Whether `r` is a join, possibly filtered */
  @scala.annotation.tailrec
  def isJoin(r: Relation): Boolean =
    r match
      case _: Join =>
        true
      case f: Filter =>
        isJoin(f.child)
      case _ =>
        false

end JoinRow
