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
package wvlet.lang.compiler

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.SQLDialect.MapSyntax.KeyValue
import wvlet.lang.model.expr.IdentifierQuote
import wvlet.lang.model.expr.NameExpr

enum DBType(
    // CREATE OR REPLACE is supported
    val supportCreateOrReplace: Boolean = false,

    // True if describe ... can be nested like select * (describe select ...)
    val supportDescribeSubQuery: Boolean = false,
    val supportSaveAsFile: Boolean = false,
    // CREATE TABLE ... WITH (options...) is supported
    val supportCreateTableWithOption: Boolean = false,
    val supportStructExpr: Boolean = false,
    val supportRowExpr: Boolean = false,
    val supportAsOfJoin: Boolean = false,
    // NATURAL joins are supported
    val supportNaturalJoin: Boolean = true,
    val arrayConstructorSyntax: SQLDialect.ArraySyntax = SQLDialect.ArraySyntax.ArrayLiteral,
    // MAP {key: value, ...} syntax or MAP(ARRAY[k1, k2, ...], ARRAY[v1, v2, ...]) syntax,
    // or map(k1, v1, k2, v2, ...) syntax
    val mapConstructorSyntax: SQLDialect.MapSyntax = KeyValue,
    // values 1, 2, ...   or (values 1, 2, ...)
    val requireParenForValues: Boolean = false,
    // RLIKE operator support (regex pattern matching)
    val supportRLike: Boolean = false,
    // Column DEFAULT clauses in CREATE TABLE are supported
    val supportColumnDefaultValues: Boolean = true,
    // Column PRIMARY KEY / UNIQUE constraints in CREATE TABLE are supported
    val supportKeyConstraints: Boolean = true,
    // Keyword of the star modifier that drops columns: `* exclude (a)` or `* except (a)`
    val starExcludeKeyword: Option[String] = None,
    // `* rename (a as b)` is supported
    val supportStarRename: Boolean = false,
    // `* exclude (t.a)` and `* rename (t.a as b)` are supported
    val supportQualifiedStarModifiers: Boolean = false,
    // The QUALIFY clause is supported
    val supportQualify: Boolean = false,
    // `* replace (a + 1 as a)` is supported
    val supportStarReplace: Boolean = false,
    // Hive and BigQuery read "x" as a string
    val identifierQuote: IdentifierQuote = IdentifierQuote.DoubleQuote,
    val stringQuote: StringQuote = StringQuote.Standard,
    // Table names have a catalog: catalog.schema.table. Hive reads such a name as schema.table and
    // the name of a metadata table
    val supportCatalogNames: Boolean = true
):
  /** `if(condition, a, b)` is a function. The others need `case when` */
  def supportIfFunction: Boolean =
    this match
      case PostgreSQL | SQLite | Redshift | Snowflake | Oracle | SQLServer =>
        false
      case _ =>
        true

  /**
    * The string literal of `s` in this database. All generated SQL must write text with this, as a
    * quote or a backslash that isn't escaped for the database lets the text run as SQL
    */
  def stringLiteral(s: String): String = stringQuote(s)

  /**
    * A name such as `catalog.schema.table` in this database, given without quotes. Only the parts
    * that aren't plain names get quotes, as quotes make a name case-sensitive
    */
  def qualifiedName(name: String): String = name.split("\\.", -1).map(namePart).mkString(".")

  /** The [[qualifiedName]] of a table, without a catalog for databases that have none */
  def tableName(name: String): String =
    val parts = name.split("\\.", -1)
    qualifiedName(
      if supportCatalogNames then
        name
      else
        parts.takeRight(2).mkString(".")
    )

  /** One part of a [[qualifiedName]], in which a dot is a character as any other */
  def namePart(part: String): String =
    if NameExpr.isPlainName(part) && !identifierQuote.isRequiredFor(part) then
      part
    else if NameExpr.isQuotedName(part) then
      identifierQuote(part.substring(1, part.length - 1).replace("\"\"", "\""))
    else
      identifierQuote(part)

  /** Whether the first element of an array is `a[0]` in the SQL of the engine */
  def countsArraysFromZero: Boolean = this == Hive || this == Snowflake

  /** Whether the engine puts NULLs first in a descending order that doesn't place them */
  def sortsNullsHigh: Boolean =
    this match
      case Hive | Snowflake | PostgreSQL | Redshift | Oracle =>
        true
      case _ =>
        false

  /**
    * True if a subquery's ORDER BY decides the order its rows reach the outer query. SQL lets an
    * engine drop it
    */
  def keepsSubqueryOrder: Boolean =
    this match
      case DBType.DuckDB | DBType.InMemory | DBType.Wvlet =>
        true
      case _ =>
        false

  /**
    * True if `/` of two integers has a fraction: 7 / 2 is 3.5, not 3. It is typed as a DOUBLE,
    * though Snowflake, MySQL, and Oracle return a decimal
    */
  def hasExactDivision: Boolean =
    this match
      case DBType.Trino | DBType.PostgreSQL | DBType.Redshift | DBType.SQLite | DBType.SQLServer =>
        false
      case _ =>
        true

  /**
    * The db_context name of this engine in the standard library, used to select `def ... in
    * <context>` function variants. The in-memory catalog follows the DuckDB dialect; the wvlet
    * columnar engine has its own `wvlet` context, which inherits the `duckdb` variants
    */
  def dialectContextName: String =
    this match
      case DBType.InMemory =>
        "duckdb"
      case other =>
        other.toString.toLowerCase

  /**
    * The db_context names whose `def ... in <context>` variants apply to this engine, most specific
    * first: `wvlet` then `duckdb` for the wvlet engine, otherwise only [[dialectContextName]]
    */
  def dialectContextChain: List[String] =
    this match
      case DBType.Wvlet =>
        List("wvlet", "duckdb")
      case _ =>
        List(dialectContextName)

  /**
    * True when calls must resolve to a function this engine is known to bind. Only the wvlet engine
    * knows its full function list ([[WvletEngineFunctionNames]]); other engines pass unknown names
    * through as SQL
    */
  def checksFunctionNames: Boolean = this == DBType.Wvlet

  case DuckDB
      extends DBType(
        supportCreateOrReplace = true,
        supportDescribeSubQuery = true,
        supportSaveAsFile = true,
        supportStructExpr = true,
        supportAsOfJoin = true,
        mapConstructorSyntax = SQLDialect.MapSyntax.KeyValue,
        starExcludeKeyword = Some("exclude"),
        supportQualify = true,
        supportStarRename = true,
        supportQualifiedStarModifiers = true,
        supportStarReplace = true
      )

  case Trino
      extends DBType(
        // Note: Trino connector may support `create or replace table` depending on the connector.
        supportCreateOrReplace = false,
        supportCreateTableWithOption = true,
        supportRowExpr = true,
        arrayConstructorSyntax = SQLDialect.ArraySyntax.ArrayPrefix,
        mapConstructorSyntax = SQLDialect.MapSyntax.ArrayPair,
        requireParenForValues = true,
        supportRLike = true,
        // Trino's CREATE TABLE grammar has no column DEFAULT clause and no key constraints
        supportColumnDefaultValues = false,
        supportKeyConstraints = false,
        supportNaturalJoin = false
      )

  case Hive
      extends DBType(
        supportCreateOrReplace = false,
        supportCreateTableWithOption = true,
        supportStructExpr = true,
        supportRowExpr = false,
        arrayConstructorSyntax = SQLDialect.ArraySyntax.ArrayFunction,
        mapConstructorSyntax = SQLDialect.MapSyntax.Pairs,
        requireParenForValues = false,
        supportRLike = true,
        supportNaturalJoin = false,
        identifierQuote = IdentifierQuote.BackQuote,
        stringQuote = StringQuote.Backslash,
        supportCatalogNames = false
      )

  case BigQuery
      extends DBType(
        starExcludeKeyword = Some("except"),
        supportQualify = true,
        supportStarReplace = true,
        supportNaturalJoin = false,
        identifierQuote = IdentifierQuote.BackQuoteWithEscapes,
        stringQuote = StringQuote.Backslash
      )

  // MySQL reads "x" as a string, too
  case MySQL
      extends DBType(
        identifierQuote = IdentifierQuote.BackQuote,
        stringQuote = StringQuote.DoubledBackslash
      )

  case PostgreSQL extends DBType
  case SQLite     extends DBType
  case Redshift   extends DBType(supportQualify = true, stringQuote = StringQuote.DoubledBackslash)
  case Snowflake
      extends DBType(
        supportCreateOrReplace = true,
        supportCreateTableWithOption = false, // Snowflake doesn't use WITH (...) syntax
        arrayConstructorSyntax = SQLDialect.ArraySyntax.ArrayPrefix,
        mapConstructorSyntax = SQLDialect.MapSyntax.KeyValue,
        requireParenForValues = true,
        supportRLike = true,
        starExcludeKeyword = Some("exclude"),
        supportQualify = true,
        supportStarRename = true,
        supportStarReplace = true,
        stringQuote = StringQuote.DoubledBackslash
      )

  case ClickHouse
      extends DBType(
        supportNaturalJoin = false,
        // A backslash is an escape in its quoted names, too
        identifierQuote = IdentifierQuote.BackQuoteWithEscapes,
        stringQuote = StringQuote.DoubledBackslash
      )

  case Oracle    extends DBType
  case SQLServer extends DBType(supportNaturalJoin = false)
  case InMemory
      extends DBType(
        // Basically same with DuckDB
        supportCreateOrReplace = true,
        supportDescribeSubQuery = true,
        supportSaveAsFile = true,
        supportStructExpr = true,
        supportAsOfJoin = true,
        mapConstructorSyntax = SQLDialect.MapSyntax.KeyValue,
        starExcludeKeyword = Some("exclude"),
        supportQualify = true,
        supportStarRename = true,
        supportStarReplace = true
      )

  // The in-process wvlet columnar engine (wvlet-engine), which executes typed plans directly.
  // Its function semantics follow DuckDB, against which the engine is conformance-tested
  case Wvlet
      extends DBType(
        supportStructExpr = true,
        supportQualify = true,
        mapConstructorSyntax = SQLDialect.MapSyntax.KeyValue
      )

  case Generic extends DBType

end DBType

object DBType:

  private val dbTypeMap = DBType.values.map(x => x.toString.toLowerCase -> x).toMap

  def fromString(name: String): DBType =
    dbTypeMap.get(name.toLowerCase) match
      case Some(t) =>
        t
      case None =>
        // Fallback to generic
        Generic

  /**
    * The database that a user names as the target of a query. Unlike the type of a connector, an
    * unknown name is an error, since the SQL would be in a dialect that nobody asked for
    */
  def ofTarget(name: String): DBType = dbTypeMap.getOrElse(
    name.toLowerCase,
    throw StatusCode
      .INVALID_ARGUMENT
      .newException(
        s"Unknown target '${name}'. Use one of ${values.map(_.toString.toLowerCase).mkString(", ")}"
      )
  )

end DBType

/** How a database reads the quotes and backslashes of a string literal */
enum StringQuote:
  /** A quote is doubled, and a backslash is a character as any other */
  case Standard

  /** A quote is doubled, and so is a backslash, which starts an escape sequence */
  case DoubledBackslash

  /** Both are escaped with a backslash. `''` isn't a quote there, but the end of the text */
  case Backslash

  /** `s` as a string literal */
  def apply(s: String): String =
    this match
      case Standard =>
        s"'${s.replace("'", "''")}'"
      case DoubledBackslash =>
        s"'${s.replace("\\", "\\\\").replace("'", "''")}'"
      case Backslash =>
        val escaped = s
          .replace("\\", "\\\\")
          .replace("'", "\\'")
          .replace("\n", "\\n")
          .replace("\r", "\\r")
        s"'${escaped}'"

end StringQuote

object SQLDialect:

  enum ArraySyntax:
    // ARRAY[1, 2, 3] syntax
    case ArrayPrefix
    // array(1, 2, 3) syntax
    case ArrayFunction
    // [1, 2, 3] syntax
    case ArrayLiteral

  enum MapSyntax:
    // MAP {key: value, ...} syntax
    case KeyValue
    // MAP(ARRAY[k1, k2, ...], ARRAY[v1, v2, ...]) syntax
    case ArrayPair
    // map(k1, v1, k2, v2, ...) syntax
    case Pairs

end SQLDialect
