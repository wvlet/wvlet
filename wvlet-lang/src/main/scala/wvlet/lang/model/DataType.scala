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
package wvlet.lang.model

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.parser.DataTypeParser
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.TermName
import wvlet.lang.compiler.TypeName
import wvlet.lang.model.DataType.GenericType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.PrimitiveType
import wvlet.lang.model.DataType.TypeParameter
import wvlet.lang.model.expr.NameExpr
import wvlet.uni.log.LogSupport
import wvlet.uni.msgpack.spi.Packer
import wvlet.uni.msgpack.spi.Unpacker
import wvlet.uni.msgpack.spi.ValueType
import wvlet.uni.weaver.Weaver
import wvlet.uni.weaver.WeaverConfig
import wvlet.uni.weaver.WeaverContext

import scala.util.Try
import scala.util.control.NonFatal

abstract class DataType(val typeName: TypeName, override val typeParams: List[DataType])
    extends Type:
  override def toString: String                                    = typeDescription
  override def bind(typeArgMap: Map[TypeName, DataType]): DataType = this

  def isUnknownType: Boolean = this == DataType.UnknownType

  def sqlExpr: String =
    if typeParams.isEmpty then
      typeName.name
    else
      s"${typeName}(${typeParams.map(_.sqlExpr).mkString(",")})"

  def wvExpr: String =
    if typeParams.isEmpty then
      typeName.name
    else
      s"${typeName}[${typeParams.map(_.wvExpr).mkString(",")}]"

  def typeDescription: String =
    val typeStr =
      if typeParams.isEmpty then
        typeName.name
      else
        s"${typeName}(${typeParams.mkString(",")})"
    if isResolved then
      typeStr
    else
      s"${typeStr}?"

  def baseTypeName: TypeName    = typeName
  override def isBound: Boolean = typeParams.forall(_.isBound)
  def isNumeric: Boolean        =
    this match
      case _: DataType.NumericType =>
        true
      case _ =>
        false

  def isRelationType: Boolean =
    this match
      case _: RelationType =>
        true
      case _ =>
        false

  override def isFunctionType: Boolean = false
  override def isResolved: Boolean
  def resolved: DataType = this

end DataType

/**
  * p A base type for representing LogicalPlan node types, which return table records
  * @param typeName
  * @param typeParams
  */
sealed abstract class RelationType(
    override val typeName: TypeName,
    override val typeParams: List[DataType]
) extends DataType(typeName, typeParams):
  def fields: List[NamedType]
  def find(f: Name => Boolean): Option[NamedType] = fields.find(x => f(x.name))

  /**
    * True when [[fields]] lists only some of the columns, e.g., for a table with no known schema.
    * Column operators such as exclude or rename then cannot expand to an explicit column list
    */
  def hasUnknownColumns: Boolean = false

  /** Whether [[fields]] lacks the names of some columns, which may be behind a field `*` */
  def hasOpenColumns: Boolean = hasUnknownColumns || fields.exists(_.name.name == "*")

  /**
    * The names in [[fields]] that several grouping keys have. Computed once for each type, as types
    * of self-joins share their inputs
    */
  def sharedKeys: List[DataType.SharedKeyName] = Nil

  /**
    * The name of the relation whose columns are unknown, used in error messages
    */
  def unknownColumnSource: Option[String] = None

  override def bind(typeArgMap: Map[TypeName, DataType]): RelationType = this

  override def typeDescription: String =
    val fieldDesc = fields.map(_.typeDescription).mkString(", ")
    s"${typeName}(${fieldDesc})${
        if isResolved then
          ""
        else
          "?"
      }"

end RelationType

object RelationType:
  private var typeCount: Int      = 0
  def newRelationTypeName: String =
    typeCount += 1
    // ULID.newULIDString
    s"_t${typeCount}"

  /** Whether `name` is one of [[newRelationTypeName]], which queries can't refer to */
  def isGeneratedName(name: String): Boolean = name.matches("_t[0-9]+")

  /**
    * The type of a column-preserving operator (add, exclude, rename, ...) that outputs `columns`
    * from `input`. Stays open when the input columns are unknown
    */
  def projectColumns(columns: List[DataType.NamedType], input: RelationType): RelationType =
    val name = Name.typeName(newRelationTypeName)
    if input.hasUnknownColumns then
      DataType.OpenProjectedType(name, columns, input)
    else
      DataType.ProjectedType(name, columns, input)

  /**
    * Find the relation visible as `name` (a table name or an alias) to an expression that reads
    * `input`, e.g. `t` of `t.id` after `from A as t`. After a group by, the columns of the relation
    * are arrays, except for the grouping keys
    */
  def findRelation(input: DataType, name: String): Option[RelationType] =
    input match
      case DataType.AliasedType(alias, base) =>
        // An alias hides the names inside
        Option.when(alias.name.equalsIgnoreCase(name))(base)
      case DataType.ConcatType(_, inputs, _) =>
        firstOf(inputs, name)
      case RelationTypeList(_, inputs) =>
        // The inputs of a join condition
        firstOf(inputs, name)
      case a: DataType.AggregationType =>
        findRelation(a.valueType, name).map { r =>
          val columns = r
            .fields
            .map { f =>
              a.keyColumns
                .find(_.isColumnOf(name, f.name))
                .map(_.column)
                .getOrElse(DataType.NamedType(f.name, DataType.ArrayType(f.dataType)))
            }
          DataType.SchemaType(None, r.typeName, columns)
        }
      case r: RelationType if r.typeName.name.equalsIgnoreCase(name) =>
        Some(r)
      case _ =>
        None

  private def firstOf(inputs: List[RelationType], name: String): Option[RelationType] = inputs
    .iterator
    .flatMap(findRelation(_, name))
    .nextOption()

end RelationType

case class RelationTypeList(override val typeName: TypeName, inputRelationTypes: List[RelationType])
    extends RelationType(typeName, Nil):
  override def isResolved: Boolean = inputRelationTypes.forall(_.isResolved)
  override lazy val sharedKeys: List[DataType.SharedKeyName] =
    inputRelationTypes.flatMap(_.sharedKeys).distinct

  override def bind(typeArgMap: Map[TypeName, DataType]): RelationTypeList =
    val inputTypes = inputRelationTypes.map(_.bind(typeArgMap))
    RelationTypeList(typeName, inputTypes)

  override def fields: List[NamedType] = inputRelationTypes.flatMap { r =>
    r.fields
  }

object DataType extends LogSupport:
  /**
    * Serialize DataType as a single parseable string so that JSON/MessagePack round-trips preserve
    * the concrete type (e.g., decimal(10,2), array(string), timestamp with time zone). Without
    * this, derived weavers fall back to a structural encoding of the abstract class that degrades
    * to a bare type name on read (#1891). `parseableText` keeps timestamp time-zone information,
    * unlike `sqlExpr`; the trailing `?` that `typeDescription` appends for unresolved types is
    * stripped before parsing.
    */
  given weaver: Weaver[DataType] =
    new Weaver[DataType]:
      override def pack(p: Packer, v: DataType, config: WeaverConfig): Unit =
        if v == null then
          p.packNil
        else
          p.packString(parseableText(v))

      override def unpack(u: Unpacker, context: WeaverContext): Unit =
        u.getNextValueType match
          case ValueType.STRING =>
            try
              val s = u.unpackString
              context.setObject(parse(s.stripSuffix("?")))
            catch
              case NonFatal(e) =>
                context.setError(e)
          case ValueType.NIL =>
            u.unpackNil
            context.setNull
          case other =>
            u.skipValue
            context.setError(
              IllegalArgumentException(s"Cannot convert ${other} to DataType, expected STRING")
            )

  /** As toString, which writes the fields of a struct as `a:long`, but as `parse` reads them */
  private def parseableText(t: DataType): String =
    t match
      case NamedType(name, fieldType) =>
        s""""${name.name}" ${parseableText(fieldType)}"""
      case _ if hasNamedField(t) =>
        s"${t.typeName}(${t.typeParams.map(parseableText).mkString(",")})"
      case _ =>
        t.toString

  def parse(s: String): DataType =
    try
      if s == null || s.isEmpty then
        NullType
      else
        DataTypeParser.parse(s)
    catch
      case NonFatal(e) =>
        throw StatusCode.SYNTAX_ERROR.newException(s"Invalid data type: ${s}", e)

  private[lang] def parse(s: String, typeParams: List[DataType]): DataType = DataTypeParser.parse(
    s,
    typeParams
  )

  private[lang] def parseSqlType(s: String, typeParams: List[TypeParameter]): DataType =
    DataTypeParser.parseSqlType(s, typeParams)

  def unapply(str: String): Option[DataType] = Try(parse(str)).toOption

  def toSQLType(t: DataType, dbType: DBType): String =
    // TODO Cover more SQL types and dialect
    t match
      case IntType | LongType =>
        "bigint"
      case ShortType | ByteType =>
        t.sqlExpr
      case FloatType | RealType | DoubleType =>
        dbType match
          case DBType.DuckDB =>
            "real"
          case _ =>
            "double"
      case StringType =>
        "varchar"
      case DurationType =>
        DurationType.sqlExpr
      case other =>
        other.typeName.toString.toLowerCase

  case class UnresolvedType(leafName: String) extends DataType(Name.typeName(leafName), Nil):
    override def typeDescription: String                             = s"${leafName}?"
    override def isResolved: Boolean                                 = false
    override def bind(typeArgMap: Map[TypeName, DataType]): DataType =
      typeArgMap.get(typeName) match
        case Some(resolved) =>
          resolved
        case None =>
          this

  val NoType =
    new DataType(Name.NoTypeName, Nil):
      override def bind(typeArgMap: Map[TypeName, DataType]): DataType = this
      override def isResolved: Boolean                                 = true

  /** Finds columns and fields by their names */
  object NamedType:
    /** The field that `name` reads: the one with this exact name, or else one in another case */
    def named(name: String, fields: List[NamedType]): Option[NamedType] = fields
      .find(_.name.name == name)
      .orElse(fields.find(_.name.name.equalsIgnoreCase(name)))

  /**
    * Used for named column types or parameter types
    * @param name
    * @param dataType
    */
  case class NamedType(name: TermName, dataType: DataType) extends DataType(dataType.typeName, Nil):
    override def bind(typeArgMap: Map[TypeName, DataType]): NamedType =
      dataType.bind(typeArgMap) match
        case resolved: DataType if resolved != dataType =>
          NamedType(name, resolved)
        case _ =>
          this

    override def isNumeric: Boolean      = dataType.isNumeric
    override def isResolved: Boolean     = dataType.isResolved
    override def typeDescription: String = s"${name}:${dataType.typeDescription}"

    /**
      * Produces a double-quoted (SQL) or backquoted name (Wvlet) name if necessary
      * @return
      */
    def toSQLAttributeName: String   = name.toSQLAttributeName
    def toWvletAttributeName: String = name.toWvletAttributeName

  /** `t` as a Wvlet query declares it. Unlike `wvExpr`, it keeps the time zone of a timestamp */
  def declarationOf(t: DataType): String =
    t match
      case TimestampType(TimestampField.TIMESTAMP, true, None) =>
        "timestamptz"
      case VarArgType(elem) =>
        s"${declarationOf(elem)}*"
      case other if other.typeParams.nonEmpty =>
        s"${quotedTypeName(other.typeName.name)}[${other
            .typeParams
            .map(declarationOf)
            .mkString(",")}]"
      case UnresolvedType(name) =>
        quotedTypeName(name)
      case UnresolvedTypeParameter(name, None) =>
        quotedTypeName(name)
      case GenericType(name, Nil) =>
        quotedTypeName(name.name)
      case other =>
        other.wvExpr

  private def quotedTypeName(name: String): String =
    val isTypeVariable = name.startsWith("$") && NameExpr.isPlainName(name.drop(1))
    if isTypeVariable then
      name
    else
      // Also a SQL type held as text, such as `row(id bigint)`, which reads back as the same text
      NameExpr.inWvlet(name)

  /** Whether `t` is a struct with named fields, or holds one */
  def hasNamedField(t: DataType): Boolean = t
    .typeParams
    .exists(p => p.isInstanceOf[NamedType] || hasNamedField(p))

  case class VarArgType(elemType: DataType) extends DataType(elemType.typeName, List(elemType)):
    override def isResolved: Boolean     = elemType.isResolved
    override def typeDescription: String = s"${elemType.typeDescription}*"

  /**
    * A type for representing relational table schemas
    */
  case class SchemaType(
      parent: Option[DataType],
      override val typeName: TypeName,
      columnTypes: List[NamedType]
  ) extends RelationType(typeName, Nil):
    def isEmpty: Boolean                 = columnTypes.isEmpty
    override def fields: List[NamedType] = columnTypes

    override def isResolved: Boolean = columnTypes.forall(_.isResolved)

    /**
      * @return
      *   true if all column types have names
      */
    def isFullyNamed: Boolean = columnTypes.forall(!_.name.isEmpty)

  case object EmptyRelationType extends RelationType(Name.typeName("<empty>"), Nil):
    override def typeDescription: String = "empty"
    override def isResolved: Boolean     = true
    override def fields: List[NamedType] = List.empty

  case class UnresolvedRelationType(
      fullName: String,
      override val typeName: TypeName = Name.NoTypeName,
      /** The name is known to be local, as that of a `with`, but its columns aren't */
      isLocal: Boolean = false
  ) extends RelationType(typeName, Nil):
    override def typeDescription: String = s"${fullName}?"
    override def isResolved: Boolean     = false
    override def fields: List[NamedType] = List.empty

    override def hasUnknownColumns: Boolean          = true
    override def unknownColumnSource: Option[String] = Some(fullName)

  case class AliasedType(alias: TypeName, baseType: RelationType)
      extends RelationType(baseType.typeName, Nil):
    override def toString = s"${alias}:=${baseType}"

    override def fields: List[NamedType]              = baseType.fields
    override lazy val sharedKeys: List[SharedKeyName] = baseType.sharedKeys
    override def typeDescription: String              = typeName.name
    override def isResolved: Boolean                  = baseType.isResolved
    override def resolved: RelationType               = baseType

    override def hasUnknownColumns: Boolean          = baseType.hasUnknownColumns
    override def unknownColumnSource: Option[String] = baseType.unknownColumnSource

  /**
    * @param ownSharedKeys
    *   the names that several grouping keys of this `agg` or `select` have
    */
  case class ProjectedType(
      override val typeName: TypeName,
      projectedColumns: List[NamedType],
      baseType: RelationType,
      ownSharedKeys: List[SharedKeyName] = Nil
  ) extends RelationType(typeName, Nil):

    override def fields: List[NamedType] = projectedColumns
    // Kept, as the type of a column can be the type of a query, as deep as the query is
    override val isResolved: Boolean                  = projectedColumns.forall(_.isResolved)
    override lazy val sharedKeys: List[SharedKeyName] =
      ownSharedKeys ++ SharedKeyName.keptBy(projectedColumns, baseType)

  /**
    * A name that several columns have, as they are grouping keys: `id` after `group by a.id, b.id`
    * and an `agg`
    *
    * @param suggestion
    *   the keys with a name for each: `a.id as a_id, b.id as b_id`
    * @param hasOneValue
    *   whether the keys read as one column, since they are the same or a join equates them
    */
  case class SharedKeyName(name: String, suggestion: String, hasOneValue: Boolean)

  object SharedKeyName:
    /** The shared names of `input` that a projection to `columns` doesn't make unique */
    private[DataType] def keptBy(
        columns: List[NamedType],
        input: RelationType
    ): List[SharedKeyName] =
      // `select *` lists its columns only after it is expanded
      val isExpanded = !columns.exists(_.name.name.endsWith("*"))
      input
        .sharedKeys
        .filter(k => !isExpanded || columns.count(_.name.name.equalsIgnoreCase(k.name)) > 1)

  /**
    * The output of a column-preserving operator over an input with unknown columns: `knownColumns`
    * plus the input's other, unknown columns
    */
  case class OpenProjectedType(
      override val typeName: TypeName,
      knownColumns: List[NamedType],
      baseType: RelationType
  ) extends RelationType(typeName, Nil):
    override def fields: List[NamedType]              = knownColumns
    override def isResolved: Boolean                  = knownColumns.forall(_.isResolved)
    override def hasUnknownColumns: Boolean           = true
    override def unknownColumnSource: Option[String]  = baseType.unknownColumnSource
    override lazy val sharedKeys: List[SharedKeyName] = SharedKeyName.keptBy(knownColumns, baseType)
    override def typeDescription: String              =
      s"${typeName}(${(knownColumns.map(_.typeDescription) :+ "*").mkString(", ")})"

  /**
    * Aggregateed record types: (key1, key2, ...) -> [record1*]
    * @param typeName
    * @param groupingKeyTypes
    * @param valueType
    * @param keyColumns
    *   the input columns that the keys read as is, e.g. `s` of `group by t.s as k`, which have one
    *   value in each group
    * @param isPivot
    *   whether the values of a pivot column are also columns, which [[fields]] doesn't list
    * @param joinRowType
    *   over a join, the type of a row of `_`: a struct per input
    */
  case class AggregationType(
      override val typeName: TypeName,
      groupingKeyTypes: List[NamedType],
      valueType: RelationType,
      keyColumns: List[KeyColumn] = Nil,
      isPivot: Boolean = false,
      joinRowType: Option[RelationType] = None
  ) extends RelationType(typeName, Nil):

    private lazy val aggregatedFields: List[NamedType] = valueType
      .fields
      .map { nt =>
        NamedType(nt.name, ArrayType(nt.dataType))
      }

    /**
      * As aggregate functions read it: in `group by upper(s) as k`, a column k of the input hides
      * the key
      */
    def ofAggregates: AggregationType = copy(groupingKeyTypes =
      groupingKeyTypes.filterNot(k =>
        !keyColumns.exists(_.column.name.name.equalsIgnoreCase(k.name.name)) &&
          valueType.fields.exists(_.name.name.equalsIgnoreCase(k.name.name))
      )
    )

    override def find(f: Name => Boolean): Option[NamedType] =
      // Resolve aggregated fields as well
      super
        .find(f)
        .orElse(keyColumns.map(_.column).find(x => f(x.name)))
        .orElse(aggregatedFields.find(x => f(x.name)))

    override def fields: List[NamedType] =
      groupingKeyTypes :+ NamedType(Name.termName("_"), ArrayType(joinRowType.getOrElse(valueType)))

    override def isResolved: Boolean = groupingKeyTypes.forall(_.isResolved) && valueType.isResolved

    override lazy val sharedKeys: List[SharedKeyName] = valueType
      .sharedKeys
      .filterNot(k => groupingKeyTypes.exists(_.name.name.equalsIgnoreCase(k.name)))

  end AggregationType

  /**
    * An input column read as is by a grouping key, with the relation name it was qualified with
    */
  case class KeyColumn(relation: Option[String], column: NamedType):
    def isColumnOf(relationName: String, columnName: Name): Boolean =
      column.name.name.equalsIgnoreCase(columnName.name) &&
        relation.forall(_.equalsIgnoreCase(relationName))

  /**
    * The columns of joined relations
    * @param mergedColumns
    *   the columns of a join on the same columns, which appear once
    */
  case class ConcatType(
      override val typeName: TypeName,
      inputTypes: List[RelationType],
      mergedColumns: Option[List[NamedType]] = None
  ) extends RelationType(typeName, Nil):

    override def fields: List[NamedType] = mergedColumns.getOrElse(inputTypes.flatMap(_.fields))
    override lazy val sharedKeys: List[SharedKeyName] = inputTypes.flatMap(_.sharedKeys).distinct
    override def isResolved: Boolean                  = inputTypes.forall(_.isResolved)

    override def hasUnknownColumns: Boolean          = inputTypes.exists(_.hasUnknownColumns)
    override def unknownColumnSource: Option[String] =
      inputTypes.flatMap(_.unknownColumnSource).headOption

//  /**
//    * Type extension
//    * @param typeName
//    * @param defs
//    */
//  case class ExtensionType(
//      override val typeName: TypeName,
//      parent: Option[DataType],
//      defs: Seq[FunctionType]
//  ) extends RelationType(typeName, Nil):
//
//    override def fields: List[NamedType] =
//      parent match
//        case Some(r: RelationType) =>
//          r.fields
//        case _ =>
//          Nil
//
//    override def isResolved = parent.exists(_.isResolved) && defs.forall(_.isResolved)

  /**
    * DataType parameter for representing concrete types like timestamp(2), and abstract types like
    * timestamp(p).
    */
  sealed abstract class TypeParameter(name: String) extends DataType(Name.typeName(name), Nil)

  case class UnresolvedTypeParameter(name: String, typeBound: Option[NameExpr])
      extends TypeParameter(name):
    override def isResolved: Boolean = false

    override def bind(typeArgMap: Map[TypeName, DataType]): DataType = typeArgMap.getOrElse(
      typeName,
      this
    )

  /**
    * Constant type used for arguments of varchar(n), char(n), decimal(p, q), etc.
    */
  case class IntConstant(value: Int) extends TypeParameter(s"${value}"):
    override def isResolved: Boolean = true

  case class TypeVariable(name: TypeName) extends TypeParameter(s"$$${name}"):
    override def isBound: Boolean    = false
    override def isResolved: Boolean = false

    override def bind(typeArgMap: Map[TypeName, DataType]): DataType =
      typeArgMap.get(name) match
        case Some(t) =>
          t
        case None =>
          this

  case class GenericType(
      override val typeName: TypeName,
      override val typeParams: List[DataType] = Nil
  ) extends DataType(typeName, typeParams):
    override def isBound: Boolean = typeParams.forall(_.isBound)

    override def bind(typeArgMap: Map[TypeName, DataType]): DataType =
      typeArgMap.get(typeName) match
        case Some(resolved) if typeParams.isEmpty =>
          resolved
        case _ =>
          GenericType(typeName, typeParams.map(_.bind(typeArgMap)))

    override def isResolved: Boolean = typeParams.forall(_.isResolved)

  enum TimestampField:
    case TIME      extends TimestampField
    case TIMESTAMP extends TimestampField

  case class TimestampType(
      field: TimestampField,
      withTimeZone: Boolean,
      precision: Option[DataType] = None
  ) extends DataType(Name.typeName(field.toString.toLowerCase), precision.toList):
    override def toString: String =
      val base =
        precision match
          case Some(p) =>
            s"${field.toString.toLowerCase}(${p.typeDescription})"
          case None =>
            field.toString.toLowerCase

      if withTimeZone then
        s"${base} with time zone"
      else
        base

    override def isResolved: Boolean = true

  private def primitiveTypes: Seq[DataType] = Seq(
    AnyType,
    NullType,
    BooleanType,
    ByteType,
    ShortType,
    IntType,
    LongType,
    FloatType,
    RealType,
    DoubleType,
    StringType,
    JsonType,
    DateType,
    DurationType,
    BinaryType
  )

  private val primitiveTypeTable: Map[TypeName, DataType] =
    primitiveTypes.map(x => x.typeName -> x).toMap ++
      Map(
        "integer"   -> IntType,
        "int32"     -> LongType,
        "bigint"    -> LongType,
        "hugeint"   -> LongType,
        "int64"     -> LongType,
        "tinyint"   -> ByteType,
        "smallint"  -> ShortType,
        "float32"   -> FloatType,
        "float64"   -> DoubleType,
        "varchar"   -> StringType,
        "utf8"      -> StringType,
        "varbinary" -> BinaryType,
        "sql"       -> SQLExprType,
        "timestamp" -> TimestampType(TimestampField.TIMESTAMP, withTimeZone = false),
        // DuckDB and PostgreSQL's short name for TIMESTAMP WITH TIME ZONE
        "timestamptz" -> TimestampType(TimestampField.TIMESTAMP, withTimeZone = true)
      ).map { case (k, v) =>
        Name.typeName(k) -> v
      }

  def getPrimitiveTypeTable: Map[TypeName, DataType] = primitiveTypeTable

  /**
    * data type names that will be mapped to GenericType
    */
  val knownGenericTypeNames: Set[TypeName] = Set(
    // trino-specific types
    "bingtile",
    "ipaddress",
    "jsonpath",
    "joniregexp",
    "tdigest",
    "qdigest",
    "uuid",
    "hyperloglog",
    "geometry",
    "p4hyperloglog",
    // lambda
    "function"
  ).map(x => Name.typeName(x))

  val knownTypeNames: Set[String] = (
    primitiveTypeTable.map(_._1.name) ++ knownGenericTypeNames.map(_.name) ++
      // char, decimal, and time are parsed with dedicated grammar rules, so they are not in the
      // primitive type table, but they must not be mistaken for type variables when they
      // appear nested in type parameters, e.g., array(decimal(10,2)). record has no dedicated
      // grammar (it parses as GenericType), but recognizing the name keeps nested forms like
      // array(record(int,string)) parseable
      Set("array", "map", "row", "struct", "char", "decimal", "time", "record")
  ).toSet

  def isKnownTypeName(s: String): Boolean = knownTypeNames.contains(s)

  def isKnownGenericTypeName(s: String): Boolean   = isKnownGenericTypeName(Name.typeName(s))
  def isKnownGenericTypeName(s: TypeName): Boolean = knownGenericTypeNames.contains(s)

  def isPrimitiveTypeName(s: String): Boolean         = isPrimitiveTypeName(Name.typeName(s))
  def isPrimitiveTypeName(tpeName: TypeName): Boolean = primitiveTypeTable.contains(tpeName)

  def getPrimitiveType(s: String): DataType = primitiveTypeTable.getOrElse(
    Name.typeName(s),
    throw new IllegalArgumentException(s"Unknown primitive type name: ${s}")
  )

  def knownPrimitiveTypes: Map[TypeName, DataType] = DataType
    .getPrimitiveTypeTable
    .map { case (name, dataType) =>
      name -> dataType
    }

  abstract class PrimitiveType(name: String) extends DataType(Name.typeName(name), Nil):
    override def bind(typeArgMap: Map[TypeName, DataType]): PrimitiveType = this
    override def isResolved: Boolean                                      = true

  // calendar date (year, month, day)
  case object DateType extends PrimitiveType("date")

  case object UnknownType extends PrimitiveType("?"):
    override def isResolved: Boolean = false

  case object AnyType     extends PrimitiveType("any")
  case object NullType    extends PrimitiveType("null")
  case object BooleanType extends PrimitiveType("boolean")

  abstract class NumericType(name: String) extends PrimitiveType(name):
    override def isResolved: Boolean = true

  // SQL names of the integer types: DuckDB alone accepts byte, short, and long
  case object ByteType extends NumericType("byte"):
    override def sqlExpr: String = "tinyint"

  case object ShortType extends NumericType("short"):
    override def sqlExpr: String = "smallint"

  case object IntType extends NumericType("int")

  case object LongType extends NumericType("long"):
    override def sqlExpr: String = "bigint"

  abstract class FractionType(name: String) extends NumericType(name):
    override def isResolved: Boolean = true

  case object FloatType  extends FractionType("float")
  case object RealType   extends FractionType("real")
  case object DoubleType extends FractionType("double")

  case class CharType(length: Option[DataType])
      extends DataType(Name.typeName("char"), length.toList):
    override def isText: Boolean     = true
    override def isResolved: Boolean = length.forall(_.isResolved)

  case object StringType extends PrimitiveType("string"):
    override def isText: Boolean = true

  case class VarcharType(length: Option[DataType])
      extends DataType(Name.typeName("varchar"), length.toList):
    override def isText: Boolean     = true
    override def isResolved: Boolean = length.forall(_.isResolved)

  case class DecimalType(precision: TypeParameter, scale: TypeParameter)
      extends DataType(Name.typeName("decimal"), List(precision, scale)):
    override def isNumeric: Boolean  = true
    override def isResolved: Boolean = precision.isResolved && scale.isResolved

  object DecimalType:
    def of(precision: Int, scale: Int): DecimalType = DecimalType(
      IntConstant(precision),
      IntConstant(scale)
    )

    def of(precision: DataType, scale: DataType): DecimalType =
      (precision, scale) match
        case (p: TypeParameter, s: TypeParameter) =>
          DecimalType(p, s)
        case _ =>
          throw IllegalArgumentException(s"Invalid DecimalType parameters (${precision}, ${scale})")

  case object JsonType extends PrimitiveType("json")

  /**
    * A length of time, such as `'7 days':duration`. SQL engines call it INTERVAL, so SQL type names
    * `interval` map here and generated SQL renders it as `interval`
    */
  case object DurationType extends PrimitiveType("duration"):
    override def sqlExpr: String = "interval"

  case object BinaryType extends PrimitiveType("binary")

  case class ArrayType(elemType: DataType) extends DataType(Name.typeName("array"), List(elemType)):
    override def isResolved: Boolean                                 = elemType.isResolved
    override def bind(typeArgMap: Map[TypeName, DataType]): DataType = ArrayType(
      elemType.bind(typeArgMap)
    )

  /** The element type of an array, with or without a fixed size as in `float[384]` */
  object AnyArrayType:
    def unapply(t: DataType): Option[DataType] =
      t match
        case ArrayType(elem) =>
          Some(elem)
        case FixedSizeArrayType(elem, _) =>
          Some(elem)
        case _ =>
          None

  case class FixedSizeArrayType(elemType: DataType, size: Int)
      extends DataType(Name.typeName("array"), List(elemType)):
    override def isResolved: Boolean                                 = elemType.isResolved
    override def bind(typeArgMap: Map[TypeName, DataType]): DataType = FixedSizeArrayType(
      elemType.bind(typeArgMap),
      size
    )

  case class MapType(keyType: DataType, valueType: DataType)
      extends DataType(Name.typeName(s"map"), List(keyType, valueType)):
    override def isResolved: Boolean = keyType.isResolved && valueType.isResolved
    override def bind(typeArgMap: Map[TypeName, DataType]): DataType = MapType(
      keyType.bind(typeArgMap),
      valueType.bind(typeArgMap)
    )

  case class RecordType(elems: List[DataType]) extends DataType(Name.typeName("record"), elems):
    private def field(name: String): Option[NamedType] = NamedType.named(
      name,
      elems.collect { case f: NamedType =>
        f
      }
    )

    def hasField(name: String): Boolean = field(name).isDefined

    /** The type of the field `name`, when known */
    def fieldType(name: String): Option[DataType] = field(name)
      .filter(f => f.isResolved && f.dataType != AnyType)
      .map(_.dataType)

    override def isResolved: Boolean                                 = elems.forall(_.isResolved)
    override def bind(typeArgMap: Map[TypeName, DataType]): DataType = RecordType(
      elems.map(_.bind(typeArgMap))
    )

  /**
    * For describing the type of 'select *'
    */
  case class EmbeddedRecordType(elems: List[DataType]) extends DataType(Name.typeName("*"), elems):
    override def typeDescription: String = elems.map(_.typeDescription).mkString(", ")
    override def isResolved: Boolean     = elems.forall(_.isResolved)

  case object SQLExprType extends DataType(Name.typeName("sql"), Nil):
    override def isResolved: Boolean = true

end DataType
