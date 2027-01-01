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
package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.SourceFile
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.ArrayType
import wvlet.lang.model.DataType.DecimalType
import wvlet.lang.model.DataType.FixedSizeArrayType
import wvlet.lang.model.DataType.GenericType
import wvlet.lang.model.DataType.IntConstant
import wvlet.lang.model.DataType.MapType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.NullType
import wvlet.lang.model.DataType.TimestampField
import wvlet.lang.model.DataType.TimestampType
import wvlet.lang.model.DataType.TypeParameter
import wvlet.lang.model.DataType.TypeVariable
import wvlet.lang.model.DataType.UnresolvedTypeParameter
import wvlet.lang.model.DataType.CharType
import wvlet.lang.model.DataType.VarcharType
import wvlet.lang.model.expr.Identifier
import wvlet.lang.model.expr.Literal
import wvlet.uni.log.LogSupport

/**
  * {{{
  *   dataType : identifier (typeParam (',' typeParam)*)?
  *   typeParam: integerLiteral | dataType
  *
  * }}}
  *
  * @param sourceFile
  */
object DataTypeParser extends LogSupport:

  /**
    * Parse a type name reported by a SQL engine or written in SQL, e.g. a catalog column type.
    * SQL-only names such as `interval` map to their Wvlet types
    */
  def parse(str: String): DataType = DataTypeParser(WvletScanner(SourceFile.fromWvletString(str)))
    .parse()

  /**
    * The type that all of `str` names, or None if some of it is left over, as `int` of `a int` is
    */
  def parseWhole(str: String): Option[DataType] =
    val scanner = WvletScanner(SourceFile.fromWvletString(str))
    scala
      .util
      .Try(DataTypeParser(scanner).parse())
      .toOption
      .filter(_ => scanner.lookAhead().token == WvletToken.EOF)

  /**
    * The type of a result column that a SQL engine reports, where a struct is a record, as in the
    * results of the Wvlet engine
    */
  def parseResultType(str: String): DataType =
    def structsAsRecords(t: DataType): DataType =
      t match
        case NamedType(name, tpe) =>
          NamedType(name, structsAsRecords(tpe))
        case ArrayType(elem) =>
          ArrayType(structsAsRecords(elem))
        case FixedSizeArrayType(elem, size) =>
          FixedSizeArrayType(structsAsRecords(elem), size)
        case MapType(k, v) =>
          MapType(structsAsRecords(k), structsAsRecords(v))
        case g: GenericType if isStruct(g.typeName.name) =>
          DataType.RecordType(g.typeParams.map(structsAsRecords))
        case other =>
          other
    structsAsRecords(DataType.parse(str))

  private def isStruct(typeName: String): Boolean = typeName == "struct" || typeName == "row"

  /**
    * Parse a type name written in a .wv source, where SQL-only names such as `interval` are not
    * type names
    */
  def parseWvlet(str: String): DataType = DataTypeParser(
    WvletScanner(SourceFile.fromWvletString(str)),
    sqlNames = false
  ).parse()

  def parse(str: String, typeParams: List[DataType]): DataType = toDataType(
    str,
    typeParams,
    sqlNames = false
  )

  /**
    * Build a type from a SQL type name, keeping element type names as written (e.g. `BIGINT` in
    * `ARRAY(BIGINT)`) so that they are rendered back in the engine's spelling
    */
  def parseSqlType(str: String, typeParams: List[DataType]): DataType = toDataType(
    str,
    typeParams,
    resolvePrimitiveParams = false,
    sqlNames = true
  )

  /** SQL type names that Wvlet spells differently */
  private val sqlTypeAliases: Map[String, DataType] = Map(
    "interval" -> DataType.DurationType,
    // Other names of DuckDB and PostgreSQL for the same types
    "float4"   -> DataType.RealType,
    "float8"   -> DataType.DoubleType,
    "int1"     -> DataType.ByteType,
    "int2"     -> DataType.ShortType,
    "int4"     -> DataType.IntType,
    "int8"     -> DataType.LongType,
    "signed"   -> DataType.IntType,
    "integral" -> DataType.IntType,
    "int16"    -> DataType.ShortType,
    "oid"      -> DataType.LongType,
    "bool"     -> DataType.BooleanType,
    "logical"  -> DataType.BooleanType,
    "text"     -> DataType.StringType,
    "bpchar"   -> DataType.StringType,
    "datetime" -> DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = false)
  )

  private def isSqlTypeAlias(name: String): Boolean = sqlTypeAliases.contains(name)

  private def unexpected(msg: String): WvletLangException = StatusCode
    .SYNTAX_ERROR
    .newException(msg)

  /**
    * Resolve a type argument naming a primitive type (e.g. `long` in `array[long]`). The parser
    * reads every bracketed name as a type parameter, which is right only for generic ones such as
    * `A` in `array[A]`
    */
  private def elementType(param: DataType): DataType =
    param match
      case UnresolvedTypeParameter(name, None) if DataType.isPrimitiveTypeName(name.toLowerCase) =>
        DataType.getPrimitiveType(name.toLowerCase)
      case other =>
        other

  private def toDataType(
      typeName: String,
      params: List[DataType],
      resolvePrimitiveParams: Boolean = true,
      sqlNames: Boolean
  ): DataType =
    def elem(p: DataType): DataType =
      if resolvePrimitiveParams then
        elementType(p)
      else
        p

    // SQL type names are case-insensitive: CAST(x AS DECIMAL(17,2)) must produce the same
    // DecimalType as decimal(17,2), not fall through to an opaque GenericType
    typeName.toLowerCase match
      case p if params.isEmpty && DataType.isPrimitiveTypeName(p) =>
        DataType.getPrimitiveType(p)
      case p if sqlNames && isSqlTypeAlias(p) =>
        sqlTypeAliases(p)
      case "varchar" if params.size <= 1 =>
        if params.isEmpty then
          DataType.getPrimitiveType("varchar")
        else
          VarcharType(params.headOption)
      case "char" if params.size <= 1 =>
        CharType(params.headOption)
      case "time" if params.size <= 1 =>
        TimestampType(TimestampField.TIME, withTimeZone = false, params.headOption)
      case "array" if params.size == 1 =>
        ArrayType(elem(params(0)))
      case "map" if params.size == 2 =>
        MapType(elem(params(0)), elem(params(1)))
      case "decimal" | "numeric" =>
        if params.size == 0 then
          // Use the default precision and scale of DuckDb
          DecimalType(IntConstant(18), IntConstant(3))
        else if params.size == 1 then
          // decimal(p) has scale 0 in Trino and DuckDB
          params(0) match
            case p: TypeParameter =>
              DecimalType(p, IntConstant(0))
            case _ =>
              throw unexpected(s"Invalid decimal type parameters: ${params}")
        else if params.size != 2 then
          throw unexpected(s"decimal type requires one or two parameters: ${params}")
        else
          (params(0), params(1)) match
            case (p: TypeParameter, s: TypeParameter) =>
              DecimalType(p, s)
            case _ =>
              throw unexpected(s"Invalid decimal type parameters: ${params}")
      case _ =>
        GenericType(Name.typeName(typeName), params)
    end match

  end toDataType

end DataTypeParser

class DataTypeParser(scanner: WvletScanner, sqlNames: Boolean = true) extends LogSupport:
  import DataTypeParser.*

  private def consume(expected: WvletToken): TokenData[WvletToken] =
    val t = scanner.nextToken()
    if t.token != expected then
      throw unexpected(s"Expected ${expected} but found ${t.token}")
    t

  private def consumeToken(): TokenData[WvletToken] =
    val t = scanner.nextToken()
    t

  private def consumeIdentifier(expected: String): TokenData[WvletToken] =
    val t = scanner.nextToken()
    if t.token != WvletToken.IDENTIFIER || t.str.toLowerCase != expected then
      throw unexpected(s"Expected ${expected} but found ${t.token}")
    t

  def parse(): DataType = dataType()

  private var nestingLevel = 0

  private def dataType(): DataType =
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.NULL =>
        consume(WvletToken.NULL)
        arraysOf(NullType)
      case l if l.isStringLiteral && t.str.toLowerCase == "null" =>
        consumeToken()
        arraysOf(NullType)
      case token if token.isIdentifier || token.isKeyword =>
        dataTypeOf(consumeToken().str)
      case _ =>
        throw unexpected(s"Unexpected token ${t}")

  /** The type that starts with the name `str`, which is consumed */
  private def dataTypeOf(str: String): DataType =
    nestingLevel += 1
    if nestingLevel > SyntaxErrorReporter.maxNesting then
      throw unexpected(s"A type is nested deeper than ${SyntaxErrorReporter.maxNesting} levels")
    val tpe = dataTypeBody(str)
    nestingLevel -= 1
    tpe

  private def dataTypeBody(str: String): DataType =
    val typeName =
      if sqlNames && isSecondWord(str, scanner.lookAhead()) then
        consumeToken()
        if str.equalsIgnoreCase("double") then
          "double"
        else
          "varchar"
      else
        str.toLowerCase
    val tpe =
      typeName match
        case "timestamp" =>
          timestampType(TimestampField.TIMESTAMP)
        case "time" =>
          timestampType(TimestampField.TIME)
        case _ if scanner.lookAhead().token == WvletToken.L_PAREN =>
          consume(WvletToken.L_PAREN)
          val params =
            if isStruct(typeName) then
              typeParams(() => structField())
            else if typeName == "enum" then
              enumValues()
            else
              typeParams(() => typeParam())
          consume(WvletToken.R_PAREN)
          toDataType(typeName, params, sqlNames = sqlNames)
        case _ =>
          toDataType(typeName, Nil, sqlNames = sqlNames)
    arraysOf(tpe)

  end dataTypeBody

  private def intValue(t: TokenData[WvletToken]): Int = Tokens
    .removeUnderscore(t.str)
    .toIntOption
    .getOrElse(throw unexpected(s"The number ${t.str} is too large"))

  /** DuckDB's list and array types of `elem`: integer[], decimal(10,2)[3], struct(k integer)[][] */
  @scala.annotation.tailrec
  private def arraysOf(elem: DataType): DataType =
    if scanner.lookAhead().token != WvletToken.L_BRACKET then
      elem
    else
      consume(WvletToken.L_BRACKET)
      val t = scanner.lookAhead()
      t.token match
        case WvletToken.R_BRACKET =>
          consume(WvletToken.R_BRACKET)
          arraysOf(ArrayType(elem))
        case WvletToken.IDENTIFIER =>
          consume(WvletToken.IDENTIFIER)
          consume(WvletToken.R_BRACKET)
          arraysOf(ArrayType(elem))
        case WvletToken.INTEGER_LITERAL =>
          val size = consume(WvletToken.INTEGER_LITERAL)
          consume(WvletToken.R_BRACKET)
          arraysOf(FixedSizeArrayType(elem, intValue(size)))
        case _ =>
          throw unexpected(s"Unexpected token ${t}")

  /** A field of a struct type: `k varchar`, `"k" varchar`, or the type alone */
  private def structField(): DataType =
    val t        = scanner.lookAhead()
    val isQuoted = t.token.isStringLiteral
    if isQuoted || t.token.isIdentifier || t.token.isKeyword then
      consumeToken()
      var name = t.str
      var end  = scanner.lookAhead()
      // "a""b" is the name a"b, which the scanner reads as two strings
      var last = t
      while isQuoted && end.token.isStringLiteral && end.offset == last.span.end do
        name += s"\"${end.str}"
        last = end
        consumeToken()
        end = scanner.lookAhead()
      val next       = end
      val startsType = next.token.isStringLiteral || next.token.isIdentifier || next.token.isKeyword
      if startsType && !isZoneOption(next) && !(sqlNames && isSecondWord(t.str, next)) then
        NamedType(Name.termName(name), dataType())
      else if isQuoted && t.str.equalsIgnoreCase("null") then
        // DuckDB quotes the type of NULL
        arraysOf(NullType)
      else
        dataTypeOf(t.str)
    else
      typeParam()

  /** The rest of `double precision` and `character varying` */
  private def isSecondWord(first: String, next: TokenData[WvletToken]): Boolean =
    first.toLowerCase match
      case "double" =>
        next.str.equalsIgnoreCase("precision")
      case "character" | "char" =>
        next.str.equalsIgnoreCase("varying")
      case _ =>
        false

  /** The start of `with time zone` or `without time zone` */
  private def isZoneOption(t: TokenData[WvletToken]): Boolean =
    t.str.equalsIgnoreCase("with") || t.str.equalsIgnoreCase("without")

  def timestampType(timestampField: TimestampField): TimestampType =
    val precision: Option[DataType] =
      scanner.lookAhead().token match
        case WvletToken.L_PAREN =>
          consume(WvletToken.L_PAREN)
          val p = typeParam()
          consume(WvletToken.R_PAREN)
          Some(p)
        case _ =>
          None

    val withTimeZone: Boolean =
      // SQL engines also write the type in upper case
      val t = scanner.lookAhead()
      if isZoneOption(t) then
        consumeToken()
        consumeIdentifier("time")
        consumeIdentifier("zone")
        t.str.equalsIgnoreCase("with")
      else
        false
    TimestampType(timestampField, withTimeZone, precision)

  end timestampType

  def typeParams(param: () => DataType = () => typeParam()): List[DataType] =
    val params = List.newBuilder[DataType]
    while !scanner.lookAhead().token.isRightParenOrBracket do
      params += param()
      if scanner.lookAhead().token == WvletToken.COMMA then
        consume(WvletToken.COMMA)
    params.result()

  private def enumValues(): List[DataType] =
    val values = List.newBuilder[DataType]
    values += enumValue()
    while scanner.lookAhead().token == WvletToken.COMMA do
      consume(WvletToken.COMMA)
      values += enumValue()
    values.result()

  /** A value of ENUM('a', 'b'), kept as the text that SQL reads */
  private def enumValue(): DataType =
    val t = scanner.lookAhead()
    if t.token != WvletToken.SINGLE_QUOTE_STRING then
      throw unexpected(s"A value of an enum is a text in single quotes: ${t}")
    val value = consumeToken().str.replace("'", "''")
    UnresolvedTypeParameter(s"'${value}'", None)

  def typeParam(): DataType =
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.INTEGER_LITERAL =>
        val i = consume(WvletToken.INTEGER_LITERAL)
        IntConstant(intValue(i))
      case s if s.isStringLiteral && t.str.toLowerCase == "null" =>
        // A workaround for MAP("NULL", "NULL") type in duckdb 1.4.0
        consumeToken()
        NullType
      case s if s.isStringLiteral =>
        val ts        = consumeToken()
        val paramName = ts.str.toLowerCase
        val paramType = dataType()
        NamedType(Name.termName(paramName), paramType)
      case WvletToken.IDENTIFIER
          if !DataType.isKnownTypeName(t.str.toLowerCase) && !t.str.equalsIgnoreCase("enum") &&
            !(sqlNames && isSqlTypeAlias(t.str.toLowerCase)) =>
        val id = consume(WvletToken.IDENTIFIER)
        TypeVariable(Name.typeName(id.str.trim))
      case _ =>
        dataType()

end DataTypeParser
