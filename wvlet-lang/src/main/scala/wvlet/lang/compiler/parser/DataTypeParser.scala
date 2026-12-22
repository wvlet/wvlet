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

  private def dataType(): DataType =
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.NULL =>
        consume(WvletToken.NULL)
        NullType
      case l if l.isStringLiteral && t.str.toLowerCase == "null" =>
        consumeToken()
        NullType
      case token if token.isIdentifier || token.isKeyword =>
        val id       = consume(t.token)
        val typeName = id.str.toLowerCase
        typeName match
          case "timestamp" =>
            timestampType(TimestampField.TIMESTAMP)
          case "time" =>
            timestampType(TimestampField.TIME)
          case other =>
            var params: List[DataType] = Nil
            val tt                     = scanner.lookAhead()
            tt.token match
              case WvletToken.L_PAREN =>
                consume(WvletToken.L_PAREN)
                params = typeParams()
                consume(WvletToken.R_PAREN)
                toDataType(typeName, params, sqlNames = sqlNames)
              case WvletToken.L_BRACKET =>
                // duckdb list types: integer[], varchar[], ...
                consume(WvletToken.L_BRACKET)
                val t2 = scanner.lookAhead()
                t2.token match
                  case WvletToken.R_BRACKET =>
                    consume(WvletToken.R_BRACKET)
                    ArrayType(toDataType(typeName, Nil, sqlNames = sqlNames))
                  case WvletToken.IDENTIFIER =>
                    consume(WvletToken.IDENTIFIER)
                    consume(WvletToken.R_BRACKET)
                    ArrayType(toDataType(typeName, Nil, sqlNames = sqlNames))
                  case WvletToken.INTEGER_LITERAL =>
                    val size = consume(WvletToken.INTEGER_LITERAL)
                    consume(WvletToken.R_BRACKET)
                    FixedSizeArrayType(
                      toDataType(typeName, Nil, sqlNames = sqlNames),
                      size.str.toInt
                    )
                  case _ =>
                    throw unexpected(s"Unexpected token ${t2}")
              case _ => // do nothing
                toDataType(typeName, params, sqlNames = sqlNames)
        end match
      case _ =>
        throw unexpected(s"Unexpected token ${t}")
    end match

  end dataType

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
      val t = scanner.lookAhead()
      t.token match
        case WvletToken.WITH =>
          consume(WvletToken.WITH)
          consumeIdentifier("time")
          consumeIdentifier("zone")
          true
        case WvletToken.IDENTIFIER if t.str == "without" =>
          consume(WvletToken.IDENTIFIER)
          consumeIdentifier("time")
          consumeIdentifier("zone")
          false
        case _ =>
          false
    TimestampType(timestampField, withTimeZone, precision)

  end timestampType

  def typeParams(): List[DataType] =
    val params = List.newBuilder[DataType]
    while !scanner.lookAhead().token.isRightParenOrBracket do
      params += typeParam()
      if scanner.lookAhead().token == WvletToken.COMMA then
        consume(WvletToken.COMMA)
    params.result()

  def typeParam(): DataType =
    val t = scanner.lookAhead()
    t.token match
      case WvletToken.INTEGER_LITERAL =>
        val i = consume(WvletToken.INTEGER_LITERAL)
        IntConstant(i.str.toInt)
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
          if !DataType.isKnownTypeName(t.str.toLowerCase) &&
            !(sqlNames && isSqlTypeAlias(t.str.toLowerCase)) =>
        val id = consume(WvletToken.IDENTIFIER)
        TypeVariable(Name.typeName(id.str.trim))
      case _ =>
        dataType()

end DataTypeParser
