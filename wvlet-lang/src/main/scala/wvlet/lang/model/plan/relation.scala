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

import wvlet.uni.util.ULID
import wvlet.lang.access.Grantee
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.typer.MissingColumnCheck
import wvlet.lang.compiler.typer.TypeInference
import wvlet.lang.compiler.TermName
import wvlet.lang.model.*
import wvlet.lang.model.DataType.*
import wvlet.lang.model.expr.*
import wvlet.uni.log.LogSupport

import scala.collection.immutable.ListMap
import scala.collection.mutable

trait Relation extends LogicalPlan:
  // Input attributes (column names) of the relation
  def relationType: RelationType
  override def inputRelationType: RelationType =
    children match
      case Nil =>
        EmptyRelationType
      case (r: Relation) :: Nil =>
        r.relationType
      case lst =>
        val inputs = lst.collect { case r: Relation =>
          r.relationType
        }
        if inputs.isEmpty then
          EmptyRelationType
        else
          RelationTypeList(Name.typeName(ULID.newULIDString), inputs)

  def isPivot: Boolean =
    this match
      case p: Pivot =>
        true
      case _ =>
        false

  def isLeaf: Boolean = children.isEmpty

// A relation that takes a single input relation
trait UnaryRelation extends Relation with UnaryPlan:
  def inputRelation: Relation                  = child
  override def inputRelationType: RelationType = child.relationType
  override def child: Relation

trait HasTableName:
  def name: TableName

type TableOrFileName = StringLiteral | QualifiedName

/**
  * A common trait for using a table name or a file name
  */
trait HasTableOrFileName:
  def target: TableOrFileName
  def isForFile: Boolean =
    target match
      case l: StringLiteral =>
        true
      case q: QualifiedName =>
        false

  def isForTable: Boolean = !isForFile
  def targetName: String  =
    target match
      case l: StringLiteral =>
        l.unquotedValue
      case q: QualifiedName =>
        q.fullName

case class SelectAsAlias(child: Relation, target: QualifiedName, span: Span)
    extends UnaryRelation
    with HasTableOrFileName:
  override def relationType: RelationType = child.relationType

case class TestRelation(child: Relation, testExpr: Expression, span: Span) extends UnaryRelation:
  override def relationType: RelationType = child.relationType

case class BracedRelation(child: Relation, span: Span) extends UnaryRelation:
  override def relationType: RelationType = child.relationType

case class AliasedRelation(
    child: Relation,
    alias: NameExpr,
    columnNames: Option[List[NamedType]],
    span: Span
) extends UnaryRelation
    with LogSupport:

  override def toString: String =
    columnNames match
      case Some(columnNames) =>
        s"AliasedRelation[${alias}](Select[${columnNames.mkString(", ")}](${child}))"
      case None =>
        s"AliasedRelation[${alias}](${child})"

  override lazy val relationType: RelationType =
    columnNames match
      case None =>
        AliasedType(Name.typeName(alias.leafName), child.relationType)
      case Some(columns) if child.relationType.hasUnknownColumns =>
        // The known columns may be anywhere, so they don't tell the types of the given names
        OpenProjectedType(Name.typeName(alias.leafName), columns, child.relationType)
      case Some(columns) =>
        // Assign the given field names to the input relation fields
        val typedColumns = columns
          .zip(child.relationType.fields)
          .map { (c, f) =>
            val dt =
              if c.isResolved then
                c
              else
                f.dataType
            NamedType(c.name, dt)
          }
        val name = Name.typeName(alias.leafName)
        if columns.size < child.relationType.fields.size then
          // The other columns keep their names
          OpenProjectedType(name, typedColumns, child.relationType)
        else
          ProjectedType(name, typedColumns, child.relationType)

end AliasedRelation

case class NamedRelation(child: Relation, name: NameExpr, span: Span)
    extends UnaryRelation
    with Selection:
  override def toString: String = s"NamedRelation[${name.fullName}](${child})"

  override def selectItems: List[Attribute] =
    // Produce a dummy AllColumns node for SQLGenerator
    List(AllColumns(Wildcard(NoSpan), None, NoSpan))

  override def relationType: RelationType = AliasedType(
    Name.typeName(name.leafName),
    child.relationType
  )

case class Values(rows: List[Expression], schema: RelationType = EmptyRelationType, span: Span)
    extends Relation
    with LeafPlan:
  override def toString: String = s"Values(${rows.mkString(", ")})"

  // Kept once the values are typed, as it reads every row
  private var typeOfRows: Option[RelationType] = None

  override def relationType: RelationType =
    if schema != EmptyRelationType then
      schema
    else
      typeOfRows.getOrElse {
        val columns = Values.columnTypesOf(rows).map(NamedType(Name.NoName, _))
        if columns.isEmpty then
          EmptyRelationType
        else
          val rowType = SchemaType(None, Name.NoTypeName, columnTypes = columns)
          if rowType.isResolved then
            typeOfRows = Some(rowType)
          rowType
      }

//  override def outputAttributes: Seq[Attribute] =
//    val values = rows.map { row =>
//      row match
//        case r: RowConstructor =>
//          r.values
//        case other =>
//          Seq(other)
//    }
//    val columns = (0 until values.head.size).map { i =>
//      MultiSourceColumn(EmptyName, values.map(_(i)), None)
//    }
//    columns

object Values:
  /**
    * The types of the columns of `rows`: the common type of their numbers, or else the first type
    * that isn't NULL. Empty if the first row isn't an array. A column with a value that isn't typed
    * yet has the first type that isn't NULL
    */
  def columnTypesOf(rows: List[Expression]): List[DataType] =
    rows.headOption match
      case Some(first: ArrayConstructor) =>
        val types = first.values.map(v => mutable.LinkedHashSet(v.dataType)).toIndexedSeq
        rows
          .tail
          .foreach {
            case row: ArrayConstructor =>
              row.values.iterator.zip(types).foreach((v, seen) => seen += v.dataType)
            case _ =>
          }
        types.map(seen => commonTypeOf(seen.toList)).toList
      case _ =>
        Nil

  private def commonTypeOf(types: List[DataType]): DataType =
    val known = types.filter(_ != NullType)
    if known.isEmpty then
      NullType
    else if !known.forall(_.isResolved) then
      known.head
    else if known.forall(TypeInference.isNumeric) then
      TypeInference.findCommonType(known) match
        case t: DataType =>
          t
        case _ =>
          known.head
    else
      known.head

end Values

trait TableInput extends Relation with LeafPlan:
  /**
    * SQL expression that represents this table input.
    */
  def sqlExpr: Expression
  // def alias: NameExpr
  // def columnNames: Option[Seq[NamedType]]

/**
  * A version of a table or database that a read pins: `at version 120` (a catalog version), `at
  * snapshot month_close` (a named version), or `at branch exp` (the latest version of a branch)
  */
enum TablePin:
  case AtVersion(version: Long)
  case AtSnapshot(name: String)
  case AtBranch(name: String)

  /**
    * The row changes of the table in versions `from` + 1 to `to` (the statement's version when
    * None), `changes(t, from: 120)`: each transaction's rows, or with `net` their sum, with the
    * change columns [[TablePin.changeColumns]] after the table's. `key` names the columns that pair
    * deletes and inserts into updates. With `since`, `changes(t, since: subscription 'etl')`, the
    * range starts after the subscription's cursor when the statement runs, and `from` is unused
    */
  case Changes(
      from: Long,
      to: Option[Long] = None,
      net: Boolean = false,
      key: Seq[String] = Nil,
      since: Option[String] = None
  )

  /**
    * The entries of a workspace whose paths match `glob` (all without one): `files(docs, '*.md')`,
    * and with `content` (`text` or `base64`) their bytes too: `read_text(docs)`,
    * `read_bytes(docs)`; `blame` gives the lines of their text files instead: `blame(docs, 'a.md')`
    */
  case Files(glob: Option[String] = None, content: Option[String] = None)

  /** The Wvlet spelling, e.g. `at version 120` */
  def wvlet: String =
    this match
      case AtVersion(v) =>
        s"at version ${v}"
      case AtSnapshot(n) =>
        s"at snapshot ${NameExpr.inWvlet(n)}"
      case AtBranch(n) =>
        s"at branch ${NameExpr.inWvlet(n)}"
      case c: Changes =>
        s"changes(${c.args})"
      case f: Files =>
        f.function

end TablePin

object TablePin:
  /** The columns `changes(t, ...)` adds after the table's own */
  val changeColumns: Seq[(String, DataType)] = Seq(
    "_change"     -> DataType.StringType,
    "_version"    -> DataType.LongType,
    "_tx_ordinal" -> DataType.LongType,
    "_tx_id"      -> DataType.StringType,
    "_author"     -> DataType.StringType,
    "_time"       -> DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = true)
  )

  extension (f: Files)
    /** The function that reads it: `files`, `read_text`, `read_bytes`, or `blame` */
    def function: String =
      f.content match
        case Some("text") =>
          "read_text"
        case Some("blame") =>
          "blame"
        case Some(_) =>
          "read_bytes"
        case None =>
          "files"

  extension (c: Changes)
    /** The arguments after the table, e.g. `from: 120, net: true` */
    def args: String =
      val key =
        c.key.map(NameExpr.inWvlet) match
          case Seq() =>
            Nil
          case Seq(k) =>
            Seq(s"key: ${k}")
          case ks =>
            Seq(s"key: [${ks.mkString(", ")}]")
      (
        c.since.fold(s"from: ${c.from}")(s => s"since: subscription '${s.replace("'", "''")}'") +:
          (c.to.map(t => s"to: ${t}").toSeq ++ Option.when(c.net)("net: true") ++ key)
      ).mkString(", ")

end TablePin

/**
  * Reference to a table structured data (tables or other query results)
  * @param name
  * @param nodeLocation
  * @param pin
  *   the version to read (`from t at version 120`); None reads the latest
  */
case class TableRef(name: QualifiedName, span: Span, pin: Option[TablePin] = None)
    extends TableInput:
  override def sqlExpr: Expression = name
  // TODO Fix to generate a correct Wvlet expression for double-quoted or dot-separated table names
  override def toString: String =
    pin match
      case Some(p) =>
        s"TableRef(${name} ${p.wvlet})"
      case None =>
        s"TableRef(${name})"

  override def relationType: RelationType =
    // A reference to a locally-scoped relation (e.g. a CTE alias or a flow stage) keeps its
    // TableRef node and carries the referenced relation type in the tpe field
    tpe match
      case r: RelationType if r.isResolved =>
        r
      case u: UnresolvedRelationType if u.isLocal =>
        u
      case _ =>
        UnresolvedRelationType(name.fullName)

  /** Whether this names a relation of the enclosing query, never one of the catalog or a model */
  def isLocal: Boolean =
    tpe match
      case u: UnresolvedRelationType =>
        u.isLocal
      case r: RelationType =>
        r.isResolved
      case _ =>
        false

end TableRef

case class TableFunctionCall(name: NameExpr, args: List[FunctionArg], span: Span)
    extends TableInput:
  override def sqlExpr: Expression        = FunctionApply(name, args, None, None, None, span)
  override def toString: String           = s"TableFunctionCall(${name}, ${args})"
  override def relationType: RelationType =
    // A table function with a derivable schema (e.g. unnest) carries it in the tpe field
    tpe match
      case r: RelationType if r.isResolved =>
        r
      case _ =>
        UnresolvedRelationType(name.fullName)

case class FileRef(path: StringLiteral, span: Span) extends TableInput:
  def filePath: String                    = path.unquotedValue
  override def sqlExpr: Expression        = path
  override def toString: String           = s"FileRef(${path})"
  override val relationType: RelationType = UnresolvedRelationType(path.unquotedValue)

case class FileScan(
    path: StringLiteral,
    // The schema of the file or UnknownRelationType before checking the file
    schema: RelationType,
    // Projected columns
    columns: List[NamedType],
    span: Span,
    // The path that the query has, where `path` may be resolved against the work folder
    written: Option[String] = None,
    // Those of `columns` that have the text of another column in a CSV file
    texts: List[FileScan.TextColumn] = Nil,
    // The materialized model that this scan is inlined for, whose table has values and no text
    valuesOf: Option[String] = None
) extends TableInput:
  def filePath: String             = path.unquotedValue
  def writtenPath: String          = written.getOrElse(filePath)
  override def sqlExpr: Expression = path
  override def toString: String    = s"FileScan(${filePath})"

  /** The name that qualifies the columns: the file name without its extensions */
  def tableName: String                   = FileScan.tableNameOf(filePath)
  override val relationType: RelationType =
    if columns.isEmpty then
      schema
    else
      ProjectedType(schema.typeName, columns, schema)

end FileScan

object FileScan:
  /** The name that qualifies the columns of a file: its name without its extensions */
  def tableNameOf(path: String): String = path.split("[/\\\\]").last.takeWhile(_ != '.')

  /** The names of text columns, which `*` passes on but the rows of a group don't have */
  val TextPrefix: String = "__wvlet_text_"

  def isText(columnName: String): Boolean = columnName.startsWith(TextPrefix)

  /** The column `name`, which has the values of `column` as they are written in the file */
  case class TextColumn(column: String, name: String)

/**
  * Raw SQL sent to a connector unparsed: the active connector, or `connector` when pinned with
  * `sql"..." in <connector>`
  */
case class RawSQL(sql: Expression, span: Span, connector: Option[String] = None) extends TableInput:
  override def sqlExpr: Expression        = sql
  override val relationType: RelationType = UnresolvedRelationType(RelationType.newRelationTypeName)

case class RawJSON(json: Expression, span: Span) extends TableInput:
  override def sqlExpr: Expression        = json
  override val relationType: RelationType = UnresolvedRelationType(RelationType.newRelationTypeName)

// A base trait that will be translated to SELECT * in SQL
trait GeneralSelection extends UnaryRelation

/**
  * A relation that only filters rows without changing the schema
  */
trait FilteringRelation extends GeneralSelection:
  override def relationType: RelationType = child.relationType

// Deduplicate (duplicate elimination) the input relation
case class Distinct(child: Project, span: Span) extends FilteringRelation with AggSelect:
  override def selectItems: List[Attribute] = child.selectItems
  override def toString: String             = s"Distinct(${child})"

/**
  * Order the rows.
  * @param readsInput
  *   Made by SQL's ORDER BY over its own SELECT: a name inside a sort key other than a bare output
  *   name reads the SELECT's input, as in SQL. A flow `order by` reads the rows before it, so its
  *   keys read the computed columns
  */
case class Sort(child: Relation, orderBy: List[SortItem], span: Span, readsInput: Boolean = false)
    extends FilteringRelation:
  override def toString: String = s"Sort[${orderBy.mkString(", ")}](${child})"

case class Limit(child: Relation, limit: LongLiteral, span: Span) extends FilteringRelation:
  override def toString: String = s"Limit[${limit.value}](${child})"

/**
  * A `limit` whose row count is an expression other than an integer literal, such as a val, a model
  * argument, or a `def` parameter. GenSQL.expand folds it into [[Limit]] once those names are
  * bound, so code generators and the engine only see literal limits.
  */
case class UnresolvedLimit(child: Relation, limit: Expression, span: Span)
    extends FilteringRelation:
  override def toString: String = s"UnresolvedLimit[${limit}](${child})"

case class Offset(child: Relation, rows: LongLiteral, span: Span) extends FilteringRelation:
  override def toString: String = s"Offset[${rows.value}](${child})"

case class Filter(child: Relation, filterExpr: Expression, span: Span) extends FilteringRelation:
  override def toString: String = s"Filter[${filterExpr}](${child})"

/**
  * SQL's QUALIFY: the rows of a SELECT where `cond` holds, after its window functions and before
  * DISTINCT and ORDER BY. A name in `cond` reads a column of the SELECT's input, or else the select
  * item with that alias
  */
case class Qualify(child: Project, cond: Expression, span: Span) extends FilteringRelation:
  override def toString: String = s"Qualify[${cond}](${child})"

/**
  * Partition write strategies for ETL operations
  */
enum PartitionWriteMode:
  case HIVE_CLUSTER_BY
  case HIVE_DISTRIBUTE_BY
  case HIVE_SORT_BY

/**
  * Generic partition write options for ETL operations
  */
case class PartitionWriteOption(
    mode: PartitionWriteMode,
    expressions: List[Expression] = Nil,
    sortItems: List[SortItem] = Nil
)

case class PartitioningHint(
    child: Relation,
    partitionWriteOptions: List[PartitionWriteOption],
    span: Span
) extends FilteringRelation:
  override def toString: String =
    s"PartitioningHint[${partitionWriteOptions.mkString(", ")}](${child})"

case class Count(child: Relation, span: Span) extends UnaryRelation with AggSelect:
  override def toString: String = s"Count(${child})"

  override def selectItems: List[Attribute] = List(
    SingleColumn(
      NameExpr.EmptyName,
      FunctionApply(
        NameExpr.fromString("count", span),
        List(FunctionArg(None, AllColumns(Wildcard(NoSpan), None, NoSpan), false, Nil, span)),
        None,
        None,
        None,
        span
      ),
      span
    )
  )

  override lazy val relationType: RelationType = SchemaType(
    parent = None,
    typeName = LongType.typeName,
    columnTypes = List(NamedType(Name.termName("count"), LongType))
  )

case class EmptyRelation(span: Span) extends Relation with LeafPlan:
  // Need to override this method so as not to create duplicate case object instances
  override def copyInstance(newArgs: Seq[AnyRef]) = this
  override def toString: String                   = s"EmptyRelation()"
  override def relationType: RelationType         = EmptyRelationType

// This node can be a pivot node for generating a SELECT statement
sealed trait Selection extends GeneralSelection:
  /**
    * Attributes corresponding to SELECT items
    */
  def selectItems: List[Attribute]

// This node can be a pivot node for generating a SELECT statement with aggregation functions
trait AggSelect extends Selection

case class Project(child: Relation, selectItems: List[Attribute], span: Span)
    extends UnaryRelation
    with AggSelect:

  override def toString: String = s"Project[${selectItems.mkString(", ")}](${child})"

  override lazy val relationType: RelationType = ProjectedType(
    Name.typeName(RelationType.newRelationTypeName),
    selectItems.map {
      case n: NamedType =>
        n
      case a =>
        NamedType(Name.termName(Project.columnName(a, child.relationType)), a.dataType)
    },
    child.relationType,
    SharedKeys.of(this)
  )

object Project:
  /**
    * The name of the column that a select item gives: its alias, or the last part of an unaliased
    * reference such as `t.id` or `s.field`, as in SQL. A method call has no name, also without
    * parentheses (`name.trim`). `t.*` is `*`, as an unqualified star is
    */
  private[lang] def columnName(item: Attribute, input: RelationType): String =
    def isReference(e: Expression): Boolean =
      e match
        case _: ContextInputRef =>
          false
        case _: Identifier =>
          true
        case DotRef(q, n, _, _) =>
          !n.isInstanceOf[Wildcard] && isReference(q) && !hasMethodsOnly(q)
        case p: ParenthesizedExpression =>
          isReference(p.child)
        case _ =>
          false

    // Whether `e` is a value without fields. An alias of an input hides a column of its name
    def hasMethodsOnly(e: Expression): Boolean =
      e match
        case p: ParenthesizedExpression =>
          hasMethodsOnly(p.child)
        case q: Identifier =>
          RelationType.findRelation(input, q.leafName).isEmpty &&
          input
            .fields
            .find(_.name.name.equalsIgnoreCase(q.leafName))
            .exists(f => isPlainValue(f.dataType))
        case _ =>
          isPlainValue(e.dataType)

    def isPlainValue(t: DataType): Boolean =
      t match
        case _: RelationType | _: DataType.RecordType | _: DataType.EmbeddedRecordType |
            _: DataType.MapType | DataType.JsonType | DataType.AnyType =>
          false
        case _ =>
          t.isResolved

    def leafName(e: Expression): String =
      e match
        case p: ParenthesizedExpression =>
          leafName(p.child)
        case n: NameExpr =>
          n.leafName
        case _ =>
          item.nameExpr.leafName

    item match
      case SingleColumn(name, DotRef(_, w: Wildcard, _, _), _) if name.isEmpty =>
        w.leafName
      case SingleColumn(name, e, _) if name.isEmpty && isReference(e) =>
        leafName(e)
      case _ =>
        item.nameExpr.leafName

  end columnName

end Project

/**
  * Transform a subset of columns in the input relation
  * @param child
  * @param transformItems
  * @param nodeLocation
  */
case class Transform(child: Relation, transformItems: List[Attribute], span: Span)
    extends UnaryRelation
    with Selection
    with LogSupport:
  override def toString: String = s"Transform[${transformItems.mkString(", ")}](${child})"
  override def selectItems: List[Attribute] = transformItems

  override lazy val relationType: RelationType =
    val inputRelation = child.relationType
    val newColumns    = List.newBuilder[NamedType]
    // Detect newly added columns
    transformItems.foreach { x =>
      if inputRelation.fields.exists(p => p.name.name != x.fullName) then
        newColumns += NamedType(Name.termName(x.nameExpr.leafName), x.dataType)
    }
    RelationType.projectColumns(
      newColumns.result() ++ child.relationType.fields,
      child.relationType
    )

/**
  * Application of a partial query to an input relation. This is an intermediate representation that
  * gets resolved by the Typer to inline the partial query body.
  *
  * Example: `from users | is_active` becomes PartialQueryApply(TableRef(users), is_active, ...)
  *
  * @param child
  *   The input relation
  * @param partialQueryRef
  *   Reference to the partial query (identifier or function call with args)
  * @param args
  *   Arguments if the partial query is parameterized
  * @param span
  *   Source location
  */
case class PartialQueryApply(
    child: Relation,
    partialQueryRef: NameExpr,
    args: List[Expression],
    span: Span
) extends UnaryRelation:
  override def toString: String =
    if args.isEmpty then
      s"PartialQueryApply[${partialQueryRef.fullName}](${child})"
    else
      s"PartialQueryApply[${partialQueryRef.fullName}(${args.mkString(", ")})](${child})"

  // The relation type will be determined after the partial query is resolved
  override def relationType: RelationType = child.relationType

// Flow-related classes have been moved to flow.scala

case class AddColumnsToRelation(child: Relation, newColumns: List[Attribute], span: Span)
    extends UnaryRelation
    with Selection
    with LogSupport:
  override def toString: String = s"Add[${newColumns.mkString(", ")}](${child})"

  override def selectItems: List[Attribute] =
    val (existing, added) = AddedColumns.selectItems(
      child,
      newColumns,
      columnNames = None,
      listsNames = false,
      span
    )
    existing ++ added

  override lazy val relationType: RelationType =
    val (existing, added) = AddedColumns.fields(inputRelationType, newColumns)
    RelationType.projectColumns(existing ++ added, child.relationType)

case class PrependColumnsToRelation(child: Relation, newColumns: List[Attribute], span: Span)
    extends UnaryRelation
    with Selection
    with LogSupport:
  override def toString: String             = s"Prepend[${newColumns.mkString(", ")}](${child})"
  override def selectItems: List[Attribute] =
    val (existing, added) = AddedColumns.selectItems(
      child,
      newColumns,
      columnNames = None,
      listsNames = false,
      span
    )
    added ++ existing

  override lazy val relationType: RelationType =
    val (existing, added) = AddedColumns.fields(inputRelationType, newColumns)
    RelationType.projectColumns(added ++ existing, child.relationType)

/**
  * The output of `add` and `add to left`: a new column with the name of an input column, ignoring
  * case, takes its place (the first one's, and the others of the name are dropped). The other new
  * columns are added
  */
private[lang] object AddedColumns:
  private type Named = (String, Attribute)

  private def named(input: RelationType, newColumns: List[Attribute]): List[Named] = newColumns.map(
    c => Project.columnName(c, input) -> c
  )

  // The type of a column with no name or of several columns has a placeholder: <empty>, *, or _
  def isPlaceholder(name: String): Boolean =
    name.isEmpty || name == "*" || name == "_" || name.startsWith("<")

  /** The kept input columns with their replacements, if any, and the columns to add */
  private def place[A](input: List[A], newColumns: List[Named])(
      nameOf: A => String
  ): (List[(A, Option[Named])], List[Named]) =
    def replaces(c: Named, a: A) = !isPlaceholder(c._1) && c._1.equalsIgnoreCase(nameOf(a))
    val replaced                 = scala.collection.mutable.Set.empty[String]
    val existing                 = input.flatMap { a =>
      newColumns.find(replaces(_, a)) match
        case None =>
          Some(a -> None)
        case r =>
          Option.when(replaced.add(nameOf(a).toLowerCase))(a -> r)
    }
    (existing, newColumns.filterNot(c => input.exists(replaces(c, _))))

  /** The names of the kept input columns `inputNames` after the replacement, and the added ones */
  def names(
      input: RelationType,
      inputNames: List[String],
      newColumns: List[Attribute]
  ): (List[String], List[String]) =
    val (existing, added) = place(inputNames, named(input, newColumns))(identity)
    (existing.map((n, r) => r.fold(n)(_._1)), added.map(_._1))

  def fields(input: RelationType, newColumns: List[Attribute]): (List[NamedType], List[NamedType]) =
    def field(c: Named)   = NamedType(Name.termName(c._1), c._2.dataType)
    val (existing, added) = place(input.fields, named(input, newColumns))(_.name.name)
    (existing.map((f, r) => r.map(field).getOrElse(f)), added.map(field))

  /**
    * The select items over `child`: those for its columns, and those to add
    *
    * @param columnNames
    *   the names of all columns of `child`, if known
    * @param listsNames
    *   select the columns by name where `columnNames` allows it, for SQL without `* replace`
    */
  def selectItems(
      child: Relation,
      newColumns: List[Attribute],
      columnNames: Option[List[String]],
      listsNames: Boolean,
      span: Span
  ): (List[Attribute], List[Attribute]) =
    val input = child.relationType
    // Without all names, some columns are still known to exist
    val names = columnNames.getOrElse {
      if isPivoted(child) then
        Nil
      else
        input.fields.map(_.name.name)
    }
    val (existing, notFound)     = place(names, named(input, newColumns))(identity)
    val (replacesUnknown, added) = notFound.partition { (name, c) =>
      columnNames.isEmpty && !isPlaceholder(name) && readsColumn(c, name, input)
    }
    val replacements = existing.flatMap(_._2) ++ replacesUnknown
    val items        =
      if replacements.isEmpty then
        List(AllColumns(Wildcard(NoSpan), None, NoSpan))
      else if listsNames && columnNames.isDefined && !names.exists(isPlaceholder) &&
        names.distinctBy(_.toLowerCase).size == names.size
      then
        existing.map { (n, r) =>
          r.map(_._2).getOrElse(SingleColumn(NameExpr.EmptyName, NameExpr.quotedName(n), span))
        }
      else
        List(
          allColumnsWithModifiers("add", input, Nil, Nil, span).copy(replaces =
            replacements.map {
              case (name, c: SingleColumn) if c.nameExpr.isEmpty =>
                c.copy(nameExpr = NameExpr.quotedName(name))
              case (_, c) =>
                c
            }
          )
        )
    (items, added.map(_._2))

  end selectItems

  /** Whether the columns of `r` are named by the values of a pivot, which its type doesn't list */
  def isPivoted(r: Relation): Boolean =
    r match
      case _: Pivot =>
        true
      case Agg(_: Pivot | Filter(_: Pivot, _, _), _, _, _) =>
        true
      case _: Project | _: Agg =>
        false
      case _: LeafPlan =>
        // Such as a reference to a CTE
        isOfPivot(r.relationType)
      case _ =>
        r.children
          .exists {
            case c: Relation =>
              isPivoted(c)
            case _ =>
              false
          }

  private def isOfPivot(t: RelationType): Boolean =
    t match
      case a: AggregationType =>
        a.isPivot
      case p: ProjectedType =>
        isOfPivot(p.baseType)
      case a: AliasedType =>
        isOfPivot(a.baseType)
      case c: ConcatType =>
        c.inputTypes.exists(isOfPivot)
      case _ =>
        false

  /** Whether `e` surely reads an input column `name`, as `k + 1` and `t.k` read `k` */
  private def readsColumn(e: Expression, name: String, input: RelationType): Boolean =
    def reads(e: Expression): Boolean =
      e match
        case c: SingleColumn =>
          reads(c.expr)
        case i: Identifier =>
          i.leafName.equalsIgnoreCase(name) && !MissingColumnCheck.isEngineName(i.leafName)
        case DotRef(q: Identifier, n, _, _)
            if RelationType.findRelation(input, q.leafName).isDefined =>
          n.leafName.equalsIgnoreCase(name)
        case d: DotRef =>
          reads(d.qualifier)
        case f: FunctionApply =>
          // The base of `f(x)` is the function's name, and `month` in `date_trunc(ts, month)` a unit
          val args = f
            .args
            .map(_.value)
            .filter {
              case i: Identifier =>
                f.args.size == 1 || !MissingColumnCheck.dateParts.contains(i.leafName.toLowerCase)
              case _ =>
                true
            }
          (args ++ f.window ++ f.filter).exists(reads) ||
          (f.base.isInstanceOf[DotRef] && reads(f.base))
        case _: LambdaExpr | _: SubQueryExpression =>
          false
        case other =>
          other.children.exists(reads)
    reads(e)

  end readsColumn

end AddedColumns

/**
  * `*` with the given star modifiers, used by column operators that can't list their input columns
  */
private def allColumnsWithModifiers(
    operatorName: String,
    input: RelationType,
    excludes: List[NameExpr],
    renames: List[Alias],
    span: Span
): AllColumnsWithModifiers = AllColumnsWithModifiers(
  operatorName,
  input.unknownColumnSource.getOrElse("the input"),
  excludes,
  renames,
  span
)

case class ExcludeColumnsFromRelation(child: Relation, columnNames: List[NameExpr], span: Span)
    extends Selection
    with LogSupport:
  override def toString: String = s"Drop[${columnNames.mkString(", ")}](${child})"

  /** Those of the input columns `columns` that are left */
  private[lang] def keep[A](columns: List[A])(nameOf: A => String): List[A] = columns.filterNot(c =>
    columnNames.exists(_.leafName.equalsIgnoreCase(nameOf(c)))
  )

  private def outputColumns: List[NamedType] = keep(inputRelationType.fields)(_.name.name)

  override def selectItems: List[Attribute] =
    if inputRelationType.hasOpenColumns then
      List(allColumnsWithModifiers("exclude", inputRelationType, columnNames, Nil, span))
    else
      outputColumns.map { c =>
        val name = NameExpr.quotedName(c.name.name, span)
        SingleColumn(NameExpr.EmptyName, name, span)
      }

  override lazy val relationType: RelationType = RelationType.projectColumns(
    outputColumns,
    child.relationType
  )

case class RenameColumnsFromRelation(child: Relation, columnAliases: List[Alias], span: Span)
    extends Selection
    with LogSupport:
  override def toString: String = s"Rename[${columnAliases.mkString(", ")}](${child})"

  /** The columns to rename, with their new names */
  private[lang] def renames: List[(NameExpr, NameExpr)] = columnAliases.collect {
    case Alias(to, from: NameExpr, _) =>
      from -> to
  }

  /** The new names of the input columns `columns` by position. The last of several wins */
  private[lang] def newNames(columns: List[InputColumn]): Map[Int, NameExpr] =
    renames.flatMap((from, to) => InputColumn.positionsOf(from, columns).map(_ -> to)).toMap

  private lazy val inputNewNames: Map[Int, NameExpr] = newNames(InputColumn.of(child))

  override def selectItems: List[Attribute] =
    if inputRelationType.hasOpenColumns then
      List(allColumnsWithModifiers("rename", inputRelationType, Nil, columnAliases, span))
    else
      knownSelectItems

  private def knownSelectItems: List[Attribute] = inputRelationType
    .fields
    .zipWithIndex
    .map { (f, i) =>
      val alias = inputNewNames.get(i).map(n => NameExpr.quotedName(n.leafName, span))
      SingleColumn(
        alias.getOrElse(NameExpr.EmptyName),
        NameExpr.quotedName(f.name.name, span),
        span
      )
    }

  override lazy val relationType: RelationType = RelationType.projectColumns(
    inputRelationType
      .fields
      .zipWithIndex
      .map((f, i) =>
        inputNewNames.get(i).fold(f)(n => NamedType(Name.termName(n.leafName), f.dataType))
      ),
    child.relationType
  )

end RenameColumnsFromRelation

case class ShiftColumns(
    child: Relation,
    isLeftShift: Boolean,
    shiftItems: List[NameExpr],
    span: Span
) extends Selection:
  override def toString: String = s"Shift[${shiftItems.mkString(", ")}](${child})"

  override def selectItems: List[Attribute] =
    if inputRelationType.hasOpenColumns then
      // Name the shifted columns explicitly and keep the other, unknown columns with a star
      val shifted = shiftItems.map(c => SingleColumn(NameExpr.EmptyName, c, span))
      val rest    = allColumnsWithModifiers("shift", inputRelationType, shiftItems, Nil, span)
      if isLeftShift then
        shifted :+ rest
      else
        rest :: shifted
    else
      outputColumns.map { c =>
        val name = NameExpr.quotedName(c.name.name, span)
        SingleColumn(NameExpr.EmptyName, name, span)
      }

  /** The positions of the input columns `columns` in their new order */
  private[lang] def shift(columns: List[InputColumn]): List[Int] =
    val shifted = shiftItems.flatMap(InputColumn.positionsOf(_, columns)).distinct
    val moved   = shifted.toSet
    val others  = columns.indices.filterNot(moved.contains).toList
    if isLeftShift then
      shifted ++ others
    else
      others ++ shifted

  private def outputColumns: List[NamedType] =
    val known   = inputRelationType.fields
    val unknown =
      if inputRelationType.hasUnknownColumns then
        shiftItems
          .map(_.leafName)
          .filterNot(n => known.exists(_.name.name.equalsIgnoreCase(n)))
          .map(n => NamedType(Name.termName(n), DataType.UnknownType))
      else
        Nil
    val all     = known ++ unknown
    val columns = InputColumn.of(child) ++ unknown.map(c => InputColumn(c.name.name))
    shift(columns).map(all(_))

  override lazy val relationType: RelationType = RelationType.projectColumns(
    outputColumns,
    child.relationType
  )

end ShiftColumns

/**
  * Aggregation operator that merges records by grouping keys and create a list of records for each
  * group
  * @param child
  * @param groupingKeys
  * @param having
  * @param nodeLocation
  */
/**
  * @param distinct
  *   `GROUP BY DISTINCT`: drop duplicate grouping sets. Set only when the keys contain ROLLUP,
  *   CUBE, or GROUPING SETS, since it changes nothing otherwise
  * @param isPreview
  *   show any value of each column instead of the rows of each group ([[GroupedRows.preview]])
  * @param isSql
  *   the GROUP BY of a SQL query, whose SELECT reads only the keys and aggregates of a group
  */
case class GroupBy(
    child: Relation,
    groupingKeys: List[GroupingKey],
    span: Span,
    distinct: Boolean = false,
    isPreview: Boolean = false,
    isSql: Boolean = false
) extends UnaryRelation:
  override def toString: String = s"GroupBy[${groupingKeys.mkString(",")}](${child})"

  override lazy val relationType: RelationType = AggregationType(
    Name.typeName(RelationType.newRelationTypeName),
    groupingKeys.map {
      case g: UnresolvedGroupingKey =>
        NamedType(Name.termName(g.name.leafName), g.child.dataType)
      case k =>
        NamedType(Name.NoName, k.dataType)
    },
    child.relationType,
    groupingKeys.flatMap(k => keyColumn(k.child)),
    joinRowType = JoinRow.of(child).map(_.relationType)
  )

  private def keyColumn(key: Expression): Option[DataType.KeyColumn] =
    val input = child.relationType

    def column(relation: Option[String], r: RelationType, name: NameExpr) = DataType
      .NamedType
      .named(name.leafName, r.fields)
      .map(DataType.KeyColumn(relation, _))

    key match
      case id: Identifier =>
        column(None, input, id)
      case DotRef(relation: Identifier, name, _, _) =>
        RelationType
          .findRelation(input, relation.unquotedValue)
          .flatMap(column(Some(relation.unquotedValue), _, name))
      case _ =>
        // A computed key, or a field of a struct
        None

end GroupBy

/**
  * Agg(Select) is an operation to report grouping keys and aggregation expressions.
  *
  * @param child
  * @param selectItems
  * @param nodeLocation
  */
case class Agg(child: Relation, keys: List[Attribute], aggExprs: List[Attribute], span: Span)
    extends UnaryRelation
    with AggSelect:
  override def selectItems: List[Attribute] = keys ++ aggExprs

  override def toString = s"AggSelect[${selectItems.mkString(", ")}](${child})"

  override lazy val relationType: RelationType = ProjectedType(
    Name.typeName(RelationType.newRelationTypeName),
    selectItems.map {
      case n: NamedType =>
        n
      case a =>
        NamedType(Name.termName(Project.columnName(a, child.relationType)), a.dataType)
    },
    child.relationType,
    SharedKeys.of(this)
  )

case class Pivot(
    child: Relation,
    pivotKeys: List[PivotKey],
    groupingKeys: List[GroupingKey],
    span: Span
) extends UnaryRelation:

  override def toString =
    s"Pivot(on:[${pivotKeys.mkString(", ")}],group_by:[${groupingKeys.mkString(", ")}],${child})"

  override lazy val relationType: RelationType = AggregationType(
    Name.typeName(RelationType.newRelationTypeName),
    groupingKeys.map {
      case g: UnresolvedGroupingKey =>
        NamedType(Name.termName(g.name.leafName), g.child.dataType)
      case k =>
        NamedType(Name.NoName, k.dataType)
    },
    // TODO Add expanded pivotKey values as fields
    child.relationType,
    isPivot = true
  )

case class PivotKey(name: Identifier, values: List[Literal], span: Span) extends Expression:
  override def children: List[Expression] = values

case class Unpivot(child: Relation, unpivotKey: UnpivotKey, span: Span) extends UnaryRelation:
  override def toString = s"Unpivot(on:${unpivotKey},${child})"

  override lazy val relationType: RelationType =
    val inputFields      = child.relationType.fields
    val unpivotedColumns = unpivotKey.targetColumns.map(_.fullName)

    val nonPivotColumns = inputFields.filterNot(f => unpivotedColumns.contains(f.name.name))
    val valueColumnName = unpivotKey.getValueColumnName
    val unpivotColumnType: DataType = SetOperation.commonNumber(
      unpivotKey
        .targetColumns
        .map { c =>
          inputFields
            .find(_.name.name == c.fullName)
            .map(_.dataType)
            .getOrElse(DataType.UnknownType)
        }
    )

    RelationType.projectColumns(
      nonPivotColumns ++
        List(
          NamedType(unpivotKey.unpivotColumnName.toTermName, StringType),
          NamedType(valueColumnName.toTermName, unpivotColumnType)
        ),
      child.relationType
    )

/**
  * unpivot (value column name) for (unpivot column name) for ((target columns),...)
  * @param unpivotColumnName
  * @param valueColumnName
  * @param targetColumns
  * @param span
  */
case class UnpivotKey(
    valueColumnName: Option[Identifier],
    unpivotColumnName: Identifier,
    targetColumns: List[Identifier],
    // includeNulls: Boolean = false,
    span: Span
) extends Expression:
  override def children: List[Expression] = Nil

  /** Get the value column name, using "value" as default if not specified */
  def getValueColumnName: Identifier = valueColumnName.getOrElse(UnquotedIdentifier("value", span))

/**
  * Tradtional SQL aggregation node with SELECT clause
  * @param child
  * @param selectItems
  * @param groupingKeys
  * @param having
  * @param nodeLocation
  */
case class SQLSelect(
    child: Relation,
    selectItems: List[Attribute],
    groupingKeys: List[GroupingKey],
    having: List[Filter],
    filters: List[Filter],
    orderBy: Seq[SortItem],
    limit: Option[Expression],
    span: Span
) extends UnaryRelation
    with Selection:
  override def toString =
    s"AggregateSelect[${groupingKeys.mkString(",")}](Select[${selectItems.mkString(
        ", "
      )}](${child}))"

  override lazy val relationType: RelationType = ProjectedType(
    Name.typeName(RelationType.newRelationTypeName),
    selectItems.map {
      case n: NamedType =>
        n
      case a =>
        NamedType(Name.termName(a.nameExpr.leafName), a.dataType)
    },
    child.relationType
  )

/**
  * SQL statement categories for classification purposes. This is separate from the Update trait
  * which is used for JDBC execution routing (executeUpdate() vs executeQuery()).
  *
  * Categories are based on SQL standard classifications:
  *   - DDL: Data Definition Language - schema modifications (CREATE, ALTER, DROP)
  *   - DML: Data Manipulation Language - data modifications (INSERT, UPDATE, DELETE)
  *   - DQL: Data Query Language - data retrieval (SELECT)
  *   - DCL: Data Control Language - access control and session management (GRANT, REVOKE, PREPARE)
  *   - TCL: Transaction Control Language - transaction management (COMMIT, ROLLBACK)
  *   - Utility: Database utilities (SHOW, DESCRIBE, EXPLAIN, USE)
  *   - Others: Unclassified statements
  */
enum StatementCategory:
  case DDL     // Data Definition Language: CREATE, ALTER, DROP, etc.
  case DML     // Data Manipulation Language: INSERT, UPDATE, DELETE, etc.
  case DQL     // Data Query Language: SELECT
  case DCL     // Data Control Language: GRANT, REVOKE, prepared statements
  case TCL     // Transaction Control Language: COMMIT, ROLLBACK, etc.
  case Utility // Utility commands: SHOW, DESCRIBE, EXPLAIN, USE, etc.
  case Others  // Unclassified statements

trait TopLevelStatement extends LogicalPlan:
  /**
    * Statement category for privilege checks and optimization. The default is Others. This is
    * purely informational and separate from the Update trait which determines JDBC routing.
    *
    * Examples:
    *   - A statement can be category=DDL but still require executeUpdate() (e.g., Truncate,
    *     CreateTableAs)
    *   - The category reflects the semantic purpose of the statement per SQL standards
    *   - Use requiresExecuteUpdate to check if JDBC executeUpdate() is needed
    *
    * @return
    *   the statement category
    */
  def category: StatementCategory = StatementCategory.Others

  /** Helper method to check if this is a DDL statement */
  def isDDL: Boolean = category == StatementCategory.DDL

  /** Helper method to check if this is a DML statement */
  def isDML: Boolean = category == StatementCategory.DML

  /** Helper method to check if this is a DQL statement */
  def isDQL: Boolean = category == StatementCategory.DQL

  /** Helper method to check if this statement requires executeUpdate() for JDBC */
  def requiresExecuteUpdate: Boolean = false

/**
  * Data Control Language (DCL) statements. DCL statements are used for access control, session
  * management, and prepared statement handling.
  *
  * Examples:
  *   - GRANT, REVOKE (access control)
  *   - PREPARE, EXECUTE, DEALLOCATE (prepared statements)
  */
trait DCL extends TopLevelStatement with LeafPlan:
  override def relationType: RelationType  = EmptyRelationType
  override def category: StatementCategory = StatementCategory.DCL

trait QueryStatement extends UnaryRelation with TopLevelStatement

case class Query(body: Relation, span: Span) extends QueryStatement with FilteringRelation:
  override def child: Relation             = body
  override def children: List[LogicalPlan] =
    val b = List.newBuilder[LogicalPlan]
    b += body
    b.result()

  override def relationType: RelationType  = body.relationType
  override def category: StatementCategory = StatementCategory.DQL

// Joins
case class Join(
    joinType: JoinType,
    left: Relation,
    right: Relation,
    cond: JoinCriteria,
    asof: Boolean,
    span: Span
) extends Relation
    with LogSupport:
  override def nodeName: String = joinType.toString

  override def children: List[LogicalPlan] = List(left, right)

  override def toString: String          = s"${joinType}[${cond}](left:${left}, right:${right})"
  def withCond(cond: JoinCriteria): Join = this.copy(cond = cond)

//
//  override def outputAttributes: Seq[Attribute] =
//    cond match
//      case ju: ResolvedJoinUsing =>
//        val joinKeys = ju.keys
//        val otherAttributes = inputAttributes
//          // Expand AllColumns here
//          .flatMap(_.outputAttributes)
//          .filter { x =>
//            !joinKeys.exists(jk => jk.nameExpr == x.nameExpr)
//          }
//        // report join keys (merged) and other attributes
//        joinKeys ++ otherAttributes
//      case _ =>
//        // Report including duplicated name columns
//        inputAttributes

  /**
    * The names of the columns that a NATURAL join matches: those of the left input that the right
    * input has too. None for other joins, and when an input's columns aren't known
    */
  def naturalKeys: Option[List[String]] =
    // A `*` that isn't expanded is a column without a name
    def known(t: RelationType): Boolean =
      t match
        case c: ConcatType =>
          c.inputTypes.forall(known)
        case a: AliasedType =>
          known(a.baseType)
        case _ =>
          !t.hasUnknownColumns && t.fields.nonEmpty &&
          t.fields.forall(f => !f.name.isEmpty && f.name.name != "*")
    cond match
      case _: NaturalJoin if known(left.relationType) && known(right.relationType) =>
        val names = right.relationType.fields.map(_.name.name.toLowerCase).toSet
        Some(left.relationType.fields.map(_.name.name).filter(n => names.contains(n.toLowerCase)))
      case _ =>
        None

  override lazy val relationType: RelationType =
    val merged: Option[List[String]] =
      cond match
        case j: JoinOnTheSameColumns =>
          Some(j.columns.map(_.leafName))
        case _ =>
          naturalKeys
    merged match
      case Some(joinColumns) =>
        // If the join condition is on the same column names, merge the column types
        val mergedColumns = List.newBuilder[NamedType]

        // The rows that only the right side has take their keys from it
        val keysOfBoth = joinType == JoinType.RightOuterJoin || joinType == JoinType.FullOuterJoin
        def isKey(f: NamedType) = joinColumns.exists(_.equalsIgnoreCase(f.name.name))
        mergedColumns ++=
          left
            .relationType
            .fields
            .map {
              case f if keysOfBoth && isKey(f) =>
                val types = right
                  .relationType
                  .fields
                  .collect {
                    case r if r.name.name.equalsIgnoreCase(f.name.name) =>
                      r.dataType
                  }
                f.copy(dataType = SetOperation.commonNumber(f.dataType :: types.toList))
              case f =>
                f
            }
        right
          .relationType
          .fields
          .foreach { f =>
            if !isKey(f) then
              mergedColumns += f
          }
        ConcatType(
          Name.typeName(RelationType.newRelationTypeName),
          List(left.relationType, right.relationType),
          Some(mergedColumns.result())
        )
      case None =>
        ConcatType(
          Name.typeName(RelationType.newRelationTypeName),
          List(left.relationType, right.relationType)
        )
    end match

  end relationType

end Join

enum JoinType(val symbol: String):
  // Exact match (= equi join)
  case InnerJoin extends JoinType("J")
  // Joins for preserving left table entries
  case LeftOuterJoin extends JoinType("LJ")
  // Joins for preserving right table entries
  case RightOuterJoin extends JoinType("RJ")
  // Joins for preserving both table entries
  case FullOuterJoin extends JoinType("FJ")
  // Cartesian product of two tables
  case CrossJoin extends JoinType("CJ")
  // From clause contains only table names, and
  // Where clause specifies join criteria
  case ImplicitJoin extends JoinType("J")

sealed trait SetOperation extends Relation with LogSupport:
  override def children: List[Relation]

  def toSQLOp: String
  def toWvOp: String

  override lazy val relationType: RelationType =
    children.map(_.relationType) match
      case Nil =>
        UnresolvedRelationType(RelationType.newRelationTypeName)
      case head :: rest =>
        SetOperation.mergeTypes(head, rest)

//  override def outputAttributes: Seq[Attribute] = mergeOutputAttributes
//  protected def mergeOutputAttributes: Seq[Attribute] =
//    // Collect all input attributes
//    def collectInputAttributes(rels: Seq[Relation]): Seq[Seq[Attribute]] = rels.flatMap {
//      case s: SetOperation =>
//        collectInputAttributes(s.children)
//      case other =>
//        Seq(
//          other
//            .outputAttributes
//            .flatMap {
//              case a: AllColumns =>
//                a.inputAttributes
//              case other =>
//                other.inputAttributes match
//                  case x if x.length <= 1 =>
//                    x
//                  case inputs =>
//                    Seq(MultiSourceColumn(EmptyName, inputs, None))
//            }
//        )
//    }
//
//    val outputAttributes: Seq[Seq[Attribute]] = collectInputAttributes(children)
//
//    // Verify all relations have the same number of columns
////    require(
////      outputAttributes.map(_.size).distinct.size == 1,
////      "All relations in set operation must have the same number of columns",
////      nodeLocation
////    )
//
//    // Transpose a set of relation columns into a list of same columns
//    // relations: (Ra(a1, a2, ...), Rb(b1, b2, ...))
//    // column lists: ((a1, b1, ...), (a2, b2, ...)
//    val sameColumnList = outputAttributes.transpose
//    sameColumnList.map { columns =>
//      val head = columns.head
//      // val qualifiers = columns.m
//      val distinctColumnNames = columns.map(_.nameExpr).distinctBy(_.leafName)
//      val col = MultiSourceColumn(
//        // If all column has the same name, use it
//        if distinctColumnNames.size == 1 then
//          distinctColumnNames.head
//        else
//          EmptyName
//        ,
//        inputs = columns.toSeq,
//        None
//      )
//        // In set operations, if different column names are merged into one column, the first column name will be used
//        .withAlias(head.nameExpr)
//      col
//    }
//
//  end mergeOutputAttributes

end SetOperation

object SetOperation:
  /** What is wrong with a set operation over queries of `left` and `right` columns */
  def columnCountMismatch(operator: String, left: Int, right: Int): String =
    s"${operator} needs the same number of columns on both sides, but got ${left} and ${right}"

  /**
    * The type of a set operation over branches of types `head` and `rest`: the names of `head`, and
    * per column a text type when a branch is text beside numbers, booleans, dates, timestamps, or
    * durations, as in DuckDB, or else their [[commonNumber]]
    */
  def mergeTypes(head: RelationType, rest: List[RelationType]): RelationType =
    val fields = head.fields
    val others = rest.map(_.fields.toIndexedSeq)
    // An open branch's known columns aren't its columns by position, and a rebuilt type isn't open
    if fields.isEmpty || head.hasUnknownColumns || rest.exists(_.hasUnknownColumns) ||
      !others.forall(_.size == fields.size)
    then
      head
    else
      val merged = fields
        .zipWithIndex
        .map { (c, i) =>
          c.copy(dataType = mergeColumn(c.dataType :: others.map(_(i).dataType)))
        }
      if merged == fields then
        head
      else if head.sharedKeys.nonEmpty then
        ProjectedType(head.typeName, merged, head)
      else
        SchemaType(None, head.typeName, merged)

  private def mergeColumn(types: List[DataType]): DataType =
    def isTextPeer(t: DataType): Boolean =
      t match
        case NullType | BooleanType | DateType | DurationType | _: TimestampType =>
          true
        case _ =>
          t.isText || t.isNumeric
    val head = types.head
    // Text branches alone (or with NULLs) keep the head's type below
    if types.exists(_.isText) && types.forall(isTextPeer) &&
      !types.forall(t => t.isText || t == NullType)
    then
      StringType
    else
      commonNumber(types)

  /**
    * The type of a column with values of all `types`: the number type that holds them all, or the
    * first type that isn't NULL
    */
  def commonNumber(types: List[DataType]): DataType =
    val known = types.filter(_ != NullType)
    val first = known.headOption.orElse(types.headOption).getOrElse(UnknownType)
    if known.forall(TypeInference.isNumeric) then
      TypeInference.findCommonType(known) match
        case t: DataType if TypeInference.isNumeric(t) =>
          t
        case _ =>
          first
    else
      first

end SetOperation

case class Concat(left: Relation, right: Relation, span: Span) extends SetOperation:
  override def toSQLOp: String          = "union all"
  override def toWvOp: String           = "concat"
  override def children: List[Relation] = List(left, right)
  override def toString                 = s"Concat(${left}, ${right})"

case class Dedup(child: Relation, span: Span) extends FilteringRelation:
  override def toString = s"Dedup(${child})"

/**
  * `apply f(args)` of a user-defined table function, which a host application registered or a
  * script runs: for each input row, the rows the function returns for its arguments, each with the
  * input row's columns and then the function's columns (a lateral join). It runs only on the Wvlet
  * engine
  *
  * @param name
  *   the function's name
  * @param args
  *   the arguments, in the order of the function's parameters
  * @param columns
  *   the columns the function adds, from its declared row type
  * @param script
  *   the script running the function, or None for a function the host registered
  */
case class UserTableFunctionApply(
    child: Relation,
    name: String,
    args: List[Expression],
    columns: List[NamedType],
    span: Span,
    script: Option[UdfScript] = None
) extends UnaryRelation:
  override def toString = s"UserTableFunctionApply[${name}(${args.mkString(", ")})](${child})"

  override def relationType: RelationType = ProjectedType(
    Name.typeName(name),
    child.relationType.fields ++ columns,
    child.relationType
  )

/**
  * `connected_components(src, dst)`: the connected components of the undirected graph whose edges
  * are the (src, dst) rows of the child, as one (node, component) row per node, where component is
  * the smallest node of the node's component. Rows with a NULL endpoint are dropped, so a node
  * without edges appears only through a self edge (node, node)
  */
case class ConnectedComponents(child: Relation, src: Expression, dst: Expression, span: Span)
    extends UnaryRelation:
  override def toString = s"ConnectedComponents(${src}, ${dst}, ${child})"

  // A def: the key type is known only after the typer types src
  override def relationType: RelationType = ProjectedType(
    Name.typeName(ConnectedComponents.name),
    List(
      NamedType(Name.termName(ConnectedComponents.nodeColumn), src.dataType),
      NamedType(Name.termName(ConnectedComponents.componentColumn), src.dataType)
    ),
    child.relationType
  )

/**
  * `reachable(src, dst)`: the walks of the directed graph whose edges are the (src, dst) rows of
  * the child, as one (origin, node, depth) row per pair of nodes linked by a path of one or more
  * edges, where depth is the length of the shortest such path. Rows with a NULL endpoint are
  * dropped.
  *
  * @param maxDepth
  *   The longest path to follow, if any
  * @param seed
  *   A condition over the `origin` column that limits the walks to the start nodes it holds for,
  *   folded in from a filter above this relation
  */
case class Reachable(
    child: Relation,
    src: Expression,
    dst: Expression,
    maxDepth: Option[Long],
    seed: Option[Expression],
    span: Span
) extends UnaryRelation:
  override def toString = s"Reachable(${src}, ${dst}, ${maxDepth}, ${seed}, ${child})"

  override def relationType: RelationType = ProjectedType(
    Name.typeName(Reachable.name),
    List(
      NamedType(Name.termName(Reachable.originColumn), src.dataType),
      NamedType(Name.termName(Reachable.nodeColumn), src.dataType),
      NamedType(Name.termName(Reachable.depthColumn), DataType.LongType)
    ),
    child.relationType
  )

object Reachable:
  /** The name of the operator, which a partial query of the same name shadows */
  val name: String         = "reachable"
  val originColumn: String = "origin"
  val nodeColumn: String   = "node"
  val depthColumn: String  = "depth"
  val maxDepthArg: String  = "max_depth"

/**
  * `search(query, column, ...)`: the rows of the child whose text columns match a full-text search
  * query, each with its BM25 score ([[wvlet.lang.api.search]]). The score depends on all rows of
  * the child, so nothing that removes rows may move below it. It runs only on the Wvlet engine
  *
  * @param query
  *   the search query, a constant string
  * @param columns
  *   the text columns to search
  * @param fieldNames
  *   the names that `name: word` in the query can use, by column
  */
case class TextSearch(
    child: Relation,
    query: Expression,
    columns: List[Expression],
    fieldNames: List[String],
    analyzer: TextAnalyzer,
    span: Span
) extends UnaryRelation:
  override def toString = s"TextSearch(${query}, ${columns.mkString(", ")}, ${child})"

  override def relationType: RelationType = ProjectedType(
    Name.typeName(TextSearch.name),
    child.relationType.fields :+
      NamedType(Name.termName(TextSearch.scoreColumn), DataType.DoubleType),
    child.relationType
  )

object TextSearch:
  /** The name of the operator, which a partial query of the same name shadows */
  val name: String         = "search"
  val scoreColumn: String  = "score"
  val tokenizerArg: String = "tokenizer"

/**
  * `nearest(column, query, k)`: the k rows of the child whose vector in `column` is nearest to the
  * query vector, nearest first, with their distances. Rows with a NULL vector are never returned.
  * Which rows are nearest depends on all rows of the child, so nothing that removes rows may move
  * below it. It runs only on the Wvlet engine
  *
  * @param query
  *   the query vector: a constant list of numbers, or a subquery that returns one
  * @param k
  *   the number of rows, a constant
  * @param effort
  *   the part of a vector index to search at least, in (0, 1]
  * @param exact
  *   whether to compare all rows even if the table has a vector index
  */
case class Nearest(
    child: Relation,
    column: Expression,
    query: Expression,
    k: Expression,
    metric: NearestMetric,
    effort: Option[Double],
    exact: Boolean,
    span: Span
) extends UnaryRelation:
  /** The query that `query` is, if it is one in parentheses and nothing else */
  def vectorQuery: Option[Relation] =
    @scala.annotation.tailrec
    def subquery(e: Expression): Option[Relation] =
      e match
        case ParenthesizedExpression(child, _) =>
          subquery(child)
        case s: SubQueryExpression =>
          Some(s.query)
        case _ =>
          None
    subquery(query)

  override def toString = s"Nearest(${column}, ${query}, ${k}, ${metric.name}, ${child})"

  override def relationType: RelationType = ProjectedType(
    Name.typeName(Nearest.name),
    child.relationType.fields :+
      NamedType(Name.termName(Nearest.distanceColumn), DataType.DoubleType),
    child.relationType
  )

end Nearest

object Nearest:
  /** The name of the operator, which a partial query of the same name shadows */
  val name: String           = "nearest"
  val distanceColumn: String = "distance"
  val metricArg: String      = "metric"
  val effortArg: String      = "effort"
  val exactArg: String       = "exact"

/** What `nearest` measures; a smaller distance is nearer */
enum NearestMetric(val name: String):
  /** 1 - the cosine of the angle between the vectors */
  case Cosine extends NearestMetric("cosine")

  /** The length of the difference (L2) */
  case Euclidean extends NearestMetric("euclidean")

  /** The inner product, negated */
  case InnerProduct extends NearestMetric("inner_product")

object NearestMetric:
  def of(name: String): Option[NearestMetric] = values.find(_.name == name)

/**
  * `cast as X`: gives the input rows the type-class mapping X of an `extend X as ...` statement, so
  * an operator such as `connected_components` can take its columns from X. The Typer checks the
  * mapping against the input and removes this node; it never reaches SQL generation.
  */
case class CastAs(child: Relation, target: NameExpr, span: Span) extends UnaryRelation:
  override def toString                   = s"CastAs[${target.fullName}](${child})"
  override def relationType: RelationType = child.relationType

object ConnectedComponents:
  /** The name of the operator, which a partial query of the same name shadows */
  val name: String            = "connected_components"
  val nodeColumn: String      = "node"
  val componentColumn: String = "component"

case class Intersect(left: Relation, right: Relation, isDistinct: Boolean, span: Span)
    extends SetOperation:
  override def toSQLOp: String =
    s"intersect${
        if isDistinct then
          ""
        else
          " all"
      }"

  override def toWvOp: String = toSQLOp

  override def children: List[Relation] = List(left, right)
  override def toString                 = s"Intersect(${left}, ${right})"

case class Except(left: Relation, right: Relation, isDistinct: Boolean, span: Span)
    extends SetOperation:
  override def toSQLOp: String =
    s"except${
        if isDistinct then
          ""
        else
          " all"
      }"

  override def toWvOp: String = toSQLOp

  override def children: List[Relation] = List(left, right)
  override def toString                 = s"Except(${left}, ${right})"

/**
  * Union operation without involving duplicate elimination
  * @param relations
  * @param nodeLocation
  */
case class Union(left: Relation, right: Relation, isDistinct: Boolean, span: Span)
    extends SetOperation:
  override def toSQLOp: String =
    s"union${
        if isDistinct then
          ""
        else
          " all"
      }"

  override def toWvOp: String =
    if isDistinct then
      "union"
    else
      "concat"

  override def children: List[Relation] = List(left, right)
  override def toString                 = s"Union(${children.mkString(",")})"

case class Unnest(columns: Seq[Expression], withOrdinality: Boolean, span: Span) extends Relation:
  override def children: List[LogicalPlan] = Nil

  override def toString = s"Unnest(withOrdinality:${withOrdinality}, ${columns.mkString(",")})"

  override lazy val relationType: RelationType =
    // TODO
    UnresolvedRelationType(RelationType.newRelationTypeName)

//  override def outputAttributes: Seq[Attribute] = columns.map {
//    case arr: ArrayConstructor =>
//      ResolvedAttribute(Name.termName(ULID.newULIDString), arr.elementType, None, arr.nodeLocation)
//    case other =>
//      SingleColumn(EmptyName, other, other.nodeLocation)
//  }

case class Lateral(query: Relation, span: Span) extends UnaryRelation:
  override def child: Relation = query

  override lazy val relationType: RelationType =
    // TODO
    UnresolvedRelationType(RelationType.newRelationTypeName)

case class LateralView(
    child: Relation,
    exprs: Seq[Expression],
    tableAlias: NameExpr,
    columnAliases: Seq[NameExpr],
    isOuter: Boolean = false,
    span: Span
) extends UnaryRelation:

  override lazy val relationType: RelationType =
    // TODO
    UnresolvedRelationType(RelationType.newRelationTypeName)

/**
  * The lowest level operator to access a table
  *
  * @param fullName
  *   original table reference name in SQL. Used for generating SQL text
  * @param table
  *   source table
  * @param columns
  *   projected columns
  */
case class TableScan(
    name: TableName,
    schema: RelationType,
    columns: List[NamedType],
    span: Span,
    // Set when the reference was resolved through a profile connector name
    // (`from <connector>.<table>`), so the executor can verify the query runs on that engine
    connectorName: Option[String] = None,
    // The version to read (`from t at version 120`); None reads the latest
    pin: Option[TablePin] = None
) extends TableInput
    with HasTableName:

  override def sqlExpr: Expression = NameExpr.fromString(name.fullName, span)

  override def relationType: RelationType =
    if columns.isEmpty then
      schema
    else
      ProjectedType(schema.typeName, columns, schema)

  override def toString: String = s"TableScan(name:${name}, columns:[${columns.mkString(", ")}])"

  override lazy val resolved = true

/**
  * Scan a model
  * @param name
  * @param schema
  * @param columns
  * @param nodeLocation
  */
case class ModelScan(
    name: TableName,
    modelArgs: List[FunctionArg],
    schema: RelationType,
    span: Span,
    // The connector of `model <name> in <connector>`, which runs the model's body
    connector: Option[String] = None
) extends Relation
    with LeafPlan
    with HasTableName:

  override def relationType: RelationType = ProjectedType(schema.typeName, schema.fields, schema)

  override def toString: String = s"ModelScan(name:${name}, schema:${schema})"

  override lazy val resolved = schema.isResolved

/**
  * CallTool invokes an MCP-shaped tool of a profile connector, or a procedure of a database's
  * catalog, ad hoc:
  * {{{
  * call slack.post_message(channel: '#reports', text: 'daily report done')
  * call prod.compact_catalog()
  * call compact_catalog()
  * }}}
  *
  * It is a leaf relation whose output is a single-row invocation summary (connector, tool, status,
  * content), so the result can be piped through query operators or verified with test statements
  *
  * @param qualifier
  *   The profile connector exposing the tool, or an imported database; None for the current
  *   database
  * @param toolName
  *   The tool or procedure to invoke
  * @param args
  *   Named arguments bound to the tool's input schema
  * @param span
  *   Source location
  */
case class CallTool(
    qualifier: Option[NameExpr],
    toolName: NameExpr,
    args: List[FunctionArg],
    span: Span
) extends Relation
    with LeafPlan:
  override def children: List[LogicalPlan] = Nil
  override def relationType: RelationType  = CallTool.resultType

object CallTool:
  /**
    * The relation type of a tool-call result: one row describing the invocation outcome
    */
  val resultType: SchemaType = SchemaType(
    None,
    Name.typeName("tool_call"),
    List(
      NamedType(Name.termName("connector"), DataType.StringType),
      NamedType(Name.termName("tool"), DataType.StringType),
      NamedType(Name.termName("status"), DataType.StringType),
      NamedType(Name.termName("content"), DataType.StringType)
    )
  )

enum ShowType:
  case models
  case tables
  case schemas
  case catalogs
  case databases
  case columns
  case query
  case functions
  case createView
  case createTable
  case createSchema
  case createMaterializedView
  case createFunction
  case grants
  case stats
  case branches
  case subscriptions
  case versions
  case log
  case currentRoles
  case roleGrants
  case session

case class Show(showType: ShowType, inExpr: NameExpr, likePattern: Option[Expression], span: Span)
    extends Relation
    with LeafPlan:
  override def relationType: RelationType =
    showType match
      case ShowType.models =>
        SchemaType(
          parent = None,
          typeName = Name.typeName("model"),
          columnTypes = List[NamedType](
            NamedType(Name.termName("name"), DataType.StringType),
            NamedType(Name.termName("args"), DataType.StringType),
            NamedType(Name.termName("description"), DataType.StringType),
            NamedType(Name.termName("package_name"), DataType.StringType)
          )
        )
      case ShowType.tables =>
        SchemaType(
          parent = None,
          typeName = Name.typeName("table"),
          columnTypes = List[NamedType](NamedType(Name.termName("name"), DataType.StringType))
        )
      case ShowType.schemas =>
        SchemaType(
          parent = None,
          typeName = Name.typeName("schema"),
          columnTypes = List[NamedType](
            NamedType(Name.termName("catalog"), DataType.StringType),
            NamedType(Name.termName("name"), DataType.StringType)
          )
        )
      case ShowType.catalogs | ShowType.databases =>
        SchemaType(
          parent = None,
          typeName = Name.typeName("catalog"),
          columnTypes = List[NamedType](NamedType(Name.termName("name"), DataType.StringType))
        )
      case ShowType.columns =>
        SchemaType(
          parent = None,
          typeName = Name.typeName("column"),
          columnTypes = List[NamedType](
            NamedType(Name.termName("column_name"), DataType.StringType),
            NamedType(Name.termName("data_type"), DataType.StringType),
            NamedType(Name.termName("is_nullable"), DataType.BooleanType),
            NamedType(Name.termName("column_default"), DataType.StringType)
          )
        )
      case ShowType.functions =>
        SchemaType(
          parent = None,
          typeName = Name.typeName("function"),
          columnTypes = List[NamedType](
            NamedType(Name.termName("name"), DataType.StringType),
            NamedType(Name.termName("description"), DataType.StringType)
          )
        )
      case ShowType.branches =>
        SchemaType(
          parent = None,
          typeName = Name.typeName("branch"),
          columnTypes = List[NamedType](
            NamedType(Name.termName("name"), DataType.StringType),
            NamedType(Name.termName("parent"), DataType.StringType),
            NamedType(Name.termName("fork_version"), DataType.LongType),
            NamedType(Name.termName("version"), DataType.LongType),
            NamedType(Name.termName("current"), DataType.BooleanType),
            NamedType(Name.termName("last_commit_millis"), DataType.LongType),
            NamedType(Name.termName("own_files"), DataType.LongType),
            NamedType(Name.termName("own_bytes"), DataType.LongType)
          )
        )
      case ShowType.subscriptions =>
        SchemaType(
          parent = None,
          typeName = Name.typeName("subscription"),
          columnTypes = List[NamedType](
            NamedType(Name.termName("name"), DataType.StringType),
            NamedType(Name.termName("tables"), DataType.StringType),
            NamedType(Name.termName("version"), DataType.LongType),
            NamedType(Name.termName("state"), DataType.StringType),
            NamedType(Name.termName("max_lag_millis"), DataType.LongType),
            NamedType(Name.termName("lag_millis"), DataType.LongType),
            NamedType(Name.termName("updated_millis"), DataType.LongType)
          )
        )
      case ShowType.versions =>
        SchemaType(
          parent = None,
          typeName = Name.typeName("version"),
          columnTypes = List[NamedType](
            NamedType(Name.termName("version"), DataType.LongType),
            NamedType(
              Name.termName("time"),
              DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = true)
            ),
            NamedType(Name.termName("change"), DataType.StringType),
            NamedType(Name.termName("row_count"), DataType.LongType),
            NamedType(Name.termName("author"), DataType.StringType)
          )
        )
      case ShowType.log =>
        SchemaType(
          parent = None,
          typeName = Name.typeName("workspace_commit"),
          columnTypes = List[NamedType](
            NamedType(Name.termName("version"), DataType.LongType),
            NamedType(Name.termName("tx_ordinal"), DataType.LongType),
            NamedType(Name.termName("tx_id"), DataType.StringType),
            NamedType(Name.termName("author"), DataType.StringType),
            NamedType(
              Name.termName("time"),
              DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = true)
            ),
            NamedType(Name.termName("message"), DataType.StringType),
            NamedType(Name.termName("added"), DataType.LongType),
            NamedType(Name.termName("modified"), DataType.LongType),
            NamedType(Name.termName("deleted"), DataType.LongType),
            NamedType(Name.termName("paths"), DataType.ArrayType(DataType.StringType))
          )
        )
      case ShowType.createView =>
        SchemaType(
          parent = None,
          typeName = Name.typeName("create_view"),
          columnTypes = List[NamedType](
            NamedType(Name.termName("create_statement"), DataType.StringType)
          )
        )
      case ShowType.createTable =>
        SchemaType(
          parent = None,
          typeName = Name.typeName("create_table"),
          columnTypes = List[NamedType](
            NamedType(Name.termName("create_statement"), DataType.StringType)
          )
        )
      case ShowType.createSchema =>
        textColumns("create_schema", "create_statement")
      case ShowType.createMaterializedView =>
        textColumns("create_materialized_view", "create_statement")
      case ShowType.createFunction =>
        textColumns("create_function", "create_statement")
      case ShowType.stats =>
        // The columns of Trino's SHOW STATS
        SchemaType(
          parent = None,
          typeName = Name.typeName("table_stats"),
          columnTypes = List[NamedType](
            NamedType(Name.termName("column_name"), DataType.StringType),
            NamedType(Name.termName("data_size"), DataType.DoubleType),
            NamedType(Name.termName("distinct_values_count"), DataType.DoubleType),
            NamedType(Name.termName("nulls_fraction"), DataType.DoubleType),
            NamedType(Name.termName("row_count"), DataType.DoubleType),
            NamedType(Name.termName("low_value"), DataType.StringType),
            NamedType(Name.termName("high_value"), DataType.StringType)
          )
        )
      case ShowType.currentRoles =>
        textColumns("current_role", "role")
      case ShowType.roleGrants =>
        textColumns("role_grant", "role_grants")
      case ShowType.session =>
        textColumns("session_property", "name", "value", "default", "type", "description")
      case ShowType.query =>
        textColumns("query", "query")
      case ShowType.grants =>
        // The columns of Trino's SHOW GRANTS, which this passes through to without a policy
        textColumns(
          "table_grant",
          "grantor",
          "grantor_type",
          "grantee",
          "grantee_type",
          "table_catalog",
          "table_schema",
          "table_name",
          "privilege_type",
          "is_grantable",
          "with_hierarchy"
        )

  private def textColumns(typeName: String, columns: String*): SchemaType = SchemaType(
    parent = None,
    typeName = Name.typeName(typeName),
    columnTypes = columns.toList.map(c => NamedType(Name.termName(c), DataType.StringType))
  )

end Show

/**
  * `show grants on <kind> <name>` or `show grants to (user|group|org) <name>`: the grants of the
  * access policy, listed by the access check. With neither, the grants the principal holds
  */
case class ShowGrants(
    objectKind: Option[String],
    objectName: NameExpr,
    grantee: Option[Grantee],
    span: Span
) extends Relation
    with LeafPlan:
  override def relationType: RelationType = ShowGrants.schema

object ShowGrants:
  val schema: SchemaType = SchemaType(
    parent = None,
    typeName = Name.typeName("grant"),
    columnTypes = List("privilege", "object_type", "object_name", "grantee_type", "grantee_name")
      .map(c => NamedType(Name.termName(c), DataType.StringType))
  )

trait RelationInspector extends QueryStatement

case class Describe(child: Relation, span: Span) extends RelationInspector:
  override def relationType: RelationType = SchemaType(
    parent = None,
    typeName = Name.typeName("table_description"),
    columnTypes = List(
      NamedType(Name.termName("column_name"), DataType.StringType),
      NamedType(Name.termName("column_type"), DataType.StringType)
    )
  )

  def descRows: Seq[ListMap[String, Any]] = child
    .relationType
    .fields
    .map { f =>
      ListMap("column_name" -> f.name.name, "column_type" -> f.dataType.typeDescription)
    }

/**
  * Sample rows of `child`. With [[SamplingMethod.rendezvous]], `keys` are the sampling keys and
  * `seed` the hash seed: a row is kept when the hash of its keys falls under the sampling rate, so
  * that every relation sampled by the same keys, rate, and seed keeps the same key values
  */
case class Sample(
    child: Relation,
    method: Option[SamplingMethod],
    size: SamplingSize,
    span: Span,
    keys: List[Expression] = Nil,
    seed: Long = 0L
) extends FilteringRelation:
  override def relationType: RelationType = child.relationType

enum SamplingMethod:
  case reservoir
  case system
  case bernoulli

  /**
    * Key-consistent (rendezvous) sampling: keep the rows whose keys hash under the sampling rate.
    * Rows of different relations with the same key values are kept or dropped together, so joins
    * over sampled relations see the same keys, and sampling by a privacy unit (e.g., a user id)
    * keeps or drops all rows of the unit. With a row count `k`, keep instead at most `k` rows of
    * each key: the rows whose hash of all their columns is the smallest, which bounds the rows (or,
    * after a `group by` of the key, the groups) each privacy unit contributes
    */
  case rendezvous

/** Hash thresholds of [[SamplingMethod.rendezvous]] */
object RendezvousSampling:
  /** The number of hash bits compared with the threshold */
  val HashBits: Int = 53

  /**
    * The threshold of the top [[HashBits]] bits of the unsigned 64-bit key hash: a row is kept when
    * `(hash >>> (64 - HashBits)) < threshold(percentage)`. 0 keeps no rows, and `1 << HashBits`
    * keeps every row with non-null keys
    */
  def threshold(percentage: Double): Long =
    if percentage.isNaN || percentage <= 0 then
      0L
    else if percentage >= 100 then
      1L << HashBits
    else
      math.floor(percentage / 100 * (1L << HashBits).toDouble).toLong

enum SamplingSize:
  case Rows(rows: Long)                 extends SamplingSize
  case Percentage(percentage: Double)   extends SamplingSize
  case PercentageExpr(expr: Expression) extends SamplingSize

/**
  * Debug operator adds a separate execution path to inspect the input relation.
  * @param child
  *   query fragment to debug
  * @param debugRelation
  *   a chain of operators for debugging
  * @param nodeLocation
  */
case class Debug(child: Relation, debugExpr: Relation, span: Span) extends FilteringRelation:
  /**
    * A partial debug expression that only contains operators inside the debug expression
    * @return
    */
  def partialDebugExpr: Relation = debugExpr
    .transformOnce {
      case r: Relation if r == child =>
        EmptyRelation(r.span)
    }
    .asInstanceOf[Relation]

  // Add debug expr as well for the ease of tree traversal
  override def children: List[LogicalPlan] = List(child, debugExpr)

/**
  * A relation that contains a query body with query definitions.
  *
  * @param isRecursive
  * @param queryDefs
  * @param queryBody
  * @param span
  */
case class WithQuery(
    isRecursive: Boolean,
    queryDefs: List[AliasedRelation],
    queryBody: Relation,
    span: Span
) extends Relation:
  override def children: List[LogicalPlan] =
    // Technically, queryDefs are not the children, rather prerequisites of the queryBody
    Nil

  /** Whether a query of WITH RECURSIVE reads itself or a later one, as a plain WITH can't */
  def readsItself: Boolean =
    isRecursive &&
      queryDefs
        .tails
        .exists {
          case d :: later =>
            val names = (d :: later).map(_.alias.leafName.toLowerCase).toSet
            d.collectAllNodes
              .exists {
                case TableRef(name: Identifier, _, _) =>
                  names.contains(name.leafName.toLowerCase)
                case _ =>
                  false
              }
          case Nil =>
            false
        }

  override def relationType: RelationType = queryBody.relationType

end WithQuery

object WithQuery:
  /**
    * The name by which a table reference may mean a CTE, in lower case. A qualified name, such as
    * `raw.orders`, is always a table
    */
  def nameReadBy(r: Relation): Option[String] =
    r match
      case t: TableRef if t.name.nameParts.size == 1 =>
        Some(t.name.leafName.toLowerCase)
      case t: TableScan if t.name.schema.isEmpty =>
        Some(t.name.name.toLowerCase)
      case _ =>
        None
