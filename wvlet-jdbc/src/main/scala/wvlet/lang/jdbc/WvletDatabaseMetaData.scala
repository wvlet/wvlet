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
package wvlet.lang.jdbc

import wvlet.lang.embedded.QueryLanguage

import java.sql.Connection
import java.sql.DatabaseMetaData
import java.sql.ResultSet
import java.sql.RowIdLifetime
import java.sql.Types

/**
  * Metadata of an embedded engine, read from its information_schema. The engine reports no catalogs
  * and no schemas, so a table's name is what a query calls it: the bare name in the default schema,
  * and `s.t` or `db.s.t` elsewhere. Saved tables are `TABLE`s and models are `VIEW`s.
  */
class WvletDatabaseMetaData(connection: WvletConnection) extends DatabaseMetaData with Unsupported:
  import WvletDatabaseMetaData.*

  private def info(sql: String): Seq[IndexedSeq[Any]] =
    connection.runIn(sql, QueryLanguage.Sql).rows

  /** The name by which a query reads a table of information_schema */
  private def nameInQueries: (Any, Any, Any) => String =
    val default =
      info("select schema_name from information_schema.schemata")
        .headOption
        .fold("main")(_(0).toString)
    (catalog, schema, table) =>
      if catalog != "memory" then
        s"${catalog}.${schema}.${table}"
      else if schema != default then
        s"${schema}.${table}"
      else
        table.toString

  // Product and driver

  override def getConnection: Connection         = connection
  override def getURL: String                    = connection.url
  override def getUserName: String               = ""
  override def getDatabaseProductName: String    = "Wvlet"
  override def getDatabaseProductVersion: String = WvletDriverImpl.version
  override def getDatabaseMajorVersion: Int      = WvletDriverImpl.versionPart(0)
  override def getDatabaseMinorVersion: Int      = WvletDriverImpl.versionPart(1)
  override def getDriverName: String             = "Wvlet JDBC Driver"
  override def getDriverVersion: String          = WvletDriverImpl.version
  override def getDriverMajorVersion: Int        = WvletDriverImpl.versionPart(0)
  override def getDriverMinorVersion: Int        = WvletDriverImpl.versionPart(1)
  override def getJDBCMajorVersion: Int          = 4
  override def getJDBCMinorVersion: Int          = 2
  override def isReadOnly: Boolean               = false
  override def usesLocalFiles: Boolean           = true
  override def usesLocalFilePerTable: Boolean    = false
  override def getSQLStateType: Int              = DatabaseMetaData.sqlStateSQL

  // Tables and columns

  override def getCatalogs: ResultSet = WvletResultSet.of(Seq("TABLE_CAT" -> "string"), Nil)

  override def getSchemas: ResultSet = WvletResultSet.of(
    Seq("TABLE_SCHEM" -> "string", "TABLE_CATALOG" -> "string"),
    Nil
  )

  override def getSchemas(catalog: String, schemaPattern: String): ResultSet = getSchemas

  override def getTableTypes: ResultSet = WvletResultSet.of(
    Seq("TABLE_TYPE" -> "string"),
    Seq(Seq("TABLE"), Seq("VIEW"))
  )

  override def getTables(
      catalog: String,
      schemaPattern: String,
      tableNamePattern: String,
      types: Array[String]
  ): ResultSet =
    val typeSet = Option(types).map(_.map(_.toUpperCase).toSet)
    val nameOf  = nameInQueries
    val tables  = info(
      "select table_catalog, table_schema, table_name, table_type from information_schema.tables"
    ).map(r => (nameOf(r(0), r(1), r(2)), r(3).toString)).sortBy(_.swap)
    val rows = tables.flatMap { (name, tableType) =>
      val tpe =
        if tableType == "VIEW" then
          "VIEW"
        else
          "TABLE"
      if matches(tableNamePattern, name) && typeSet.forall(_.contains(tpe)) then
        Some(Seq(null, null, name, tpe, null, null, null, null, null, null))
      else
        None
    }
    WvletResultSet.of(tableColumns, rows)

  override def getColumns(
      catalog: String,
      schemaPattern: String,
      tableNamePattern: String,
      columnNamePattern: String
  ): ResultSet =
    val nameOf  = nameInQueries
    val columns = info(
      """select table_catalog, table_schema, table_name, column_name, ordinal_position, data_type
        |from information_schema.columns""".stripMargin
    ).map { r =>
        (nameOf(r(0), r(1), r(2)), Values.toLong(r(4)).toInt, r(3).toString, r(5).toString)
      }
      .sortBy(c => (c._1, c._2))
    val rows = columns.flatMap { (table, position, column, tpe) =>
      if matches(tableNamePattern, table) && matches(columnNamePattern, column) then
        Some(
          Seq(
            null,
            null,
            table,
            column,
            JdbcTypes.sqlType(tpe),
            JdbcTypes.sqlTypeName(tpe),
            JdbcTypes.precision(tpe),
            null,
            JdbcTypes.scale(tpe),
            10,
            DatabaseMetaData.columnNullableUnknown,
            null,
            null,
            null,
            null,
            null,
            position,
            "",
            null,
            null,
            null,
            null,
            "NO",
            "NO"
          )
        )
      else
        None
      end if
    }
    WvletResultSet.of(columnColumns, rows)

  end getColumns

  override def getTypeInfo: ResultSet =
    val rows = typeInfoNames.map { t =>
      val code                 = JdbcTypes.sqlType(t)
      val quote: String | Null =
        if code == Types.VARCHAR || code == Types.DATE || code == Types.TIMESTAMP then
          "'"
        else
          null
      Seq(
        JdbcTypes.sqlTypeName(t),
        code,
        JdbcTypes.precision(t),
        quote,
        quote,
        null,
        DatabaseMetaData.typeNullable,
        code == Types.VARCHAR,
        DatabaseMetaData.typeSearchable,
        !JdbcTypes.isSigned(t),
        code == Types.DECIMAL,
        false,
        t,
        0,
        JdbcTypes.scale(t),
        null,
        null,
        10
      )
    }
    WvletResultSet.of(typeInfoColumns, rows)

  end getTypeInfo

  // Relations the engine doesn't have: keys, indexes, procedures, functions, privileges

  override def getPrimaryKeys(catalog: String, schema: String, table: String): ResultSet = empty(
    "TABLE_CAT",
    "TABLE_SCHEM",
    "TABLE_NAME",
    "COLUMN_NAME",
    "KEY_SEQ:int",
    "PK_NAME"
  )

  private val keyColumns = Seq(
    "PKTABLE_CAT",
    "PKTABLE_SCHEM",
    "PKTABLE_NAME",
    "PKCOLUMN_NAME",
    "FKTABLE_CAT",
    "FKTABLE_SCHEM",
    "FKTABLE_NAME",
    "FKCOLUMN_NAME",
    "KEY_SEQ:int",
    "UPDATE_RULE:int",
    "DELETE_RULE:int",
    "FK_NAME",
    "PK_NAME",
    "DEFERRABILITY:int"
  )

  override def getImportedKeys(catalog: String, schema: String, table: String): ResultSet = empty(
    keyColumns*
  )

  override def getExportedKeys(catalog: String, schema: String, table: String): ResultSet = empty(
    keyColumns*
  )

  override def getCrossReference(
      parentCatalog: String,
      parentSchema: String,
      parentTable: String,
      foreignCatalog: String,
      foreignSchema: String,
      foreignTable: String
  ): ResultSet = empty(keyColumns*)

  override def getIndexInfo(
      catalog: String,
      schema: String,
      table: String,
      unique: Boolean,
      approximate: Boolean
  ): ResultSet = empty(
    "TABLE_CAT",
    "TABLE_SCHEM",
    "TABLE_NAME",
    "NON_UNIQUE:boolean",
    "INDEX_QUALIFIER",
    "INDEX_NAME",
    "TYPE:int",
    "ORDINAL_POSITION:int",
    "COLUMN_NAME",
    "ASC_OR_DESC",
    "CARDINALITY:long",
    "PAGES:long",
    "FILTER_CONDITION"
  )

  override def getBestRowIdentifier(
      catalog: String,
      schema: String,
      table: String,
      scope: Int,
      nullable: Boolean
  ): ResultSet = empty(
    "SCOPE:int",
    "COLUMN_NAME",
    "DATA_TYPE:int",
    "TYPE_NAME",
    "COLUMN_SIZE:int",
    "BUFFER_LENGTH:int",
    "DECIMAL_DIGITS:int",
    "PSEUDO_COLUMN:int"
  )

  override def getVersionColumns(catalog: String, schema: String, table: String): ResultSet = empty(
    "SCOPE:int",
    "COLUMN_NAME",
    "DATA_TYPE:int",
    "TYPE_NAME",
    "COLUMN_SIZE:int",
    "BUFFER_LENGTH:int",
    "DECIMAL_DIGITS:int",
    "PSEUDO_COLUMN:int"
  )

  override def getProcedures(
      catalog: String,
      schemaPattern: String,
      procedureNamePattern: String
  ): ResultSet = empty(
    "PROCEDURE_CAT",
    "PROCEDURE_SCHEM",
    "PROCEDURE_NAME",
    "RESERVED1",
    "RESERVED2",
    "RESERVED3",
    "REMARKS",
    "PROCEDURE_TYPE:int",
    "SPECIFIC_NAME"
  )

  override def getProcedureColumns(
      catalog: String,
      schemaPattern: String,
      procedureNamePattern: String,
      columnNamePattern: String
  ): ResultSet = empty(
    "PROCEDURE_CAT",
    "PROCEDURE_SCHEM",
    "PROCEDURE_NAME",
    "COLUMN_NAME",
    "COLUMN_TYPE:int",
    "DATA_TYPE:int",
    "TYPE_NAME",
    "PRECISION:int",
    "LENGTH:int",
    "SCALE:int",
    "RADIX:int",
    "NULLABLE:int",
    "REMARKS",
    "COLUMN_DEF",
    "SQL_DATA_TYPE:int",
    "SQL_DATETIME_SUB:int",
    "CHAR_OCTET_LENGTH:int",
    "ORDINAL_POSITION:int",
    "IS_NULLABLE",
    "SPECIFIC_NAME"
  )

  override def getFunctions(
      catalog: String,
      schemaPattern: String,
      functionNamePattern: String
  ): ResultSet = empty(
    "FUNCTION_CAT",
    "FUNCTION_SCHEM",
    "FUNCTION_NAME",
    "REMARKS",
    "FUNCTION_TYPE:int",
    "SPECIFIC_NAME"
  )

  override def getFunctionColumns(
      catalog: String,
      schemaPattern: String,
      functionNamePattern: String,
      columnNamePattern: String
  ): ResultSet = empty(
    "FUNCTION_CAT",
    "FUNCTION_SCHEM",
    "FUNCTION_NAME",
    "COLUMN_NAME",
    "COLUMN_TYPE:int",
    "DATA_TYPE:int",
    "TYPE_NAME",
    "PRECISION:int",
    "LENGTH:int",
    "SCALE:int",
    "RADIX:int",
    "NULLABLE:int",
    "REMARKS",
    "CHAR_OCTET_LENGTH:int",
    "ORDINAL_POSITION:int",
    "IS_NULLABLE",
    "SPECIFIC_NAME"
  )

  override def getTablePrivileges(
      catalog: String,
      schemaPattern: String,
      tableNamePattern: String
  ): ResultSet = empty(
    "TABLE_CAT",
    "TABLE_SCHEM",
    "TABLE_NAME",
    "GRANTOR",
    "GRANTEE",
    "PRIVILEGE",
    "IS_GRANTABLE"
  )

  override def getColumnPrivileges(
      catalog: String,
      schema: String,
      table: String,
      columnNamePattern: String
  ): ResultSet = empty(
    "TABLE_CAT",
    "TABLE_SCHEM",
    "TABLE_NAME",
    "COLUMN_NAME",
    "GRANTOR",
    "GRANTEE",
    "PRIVILEGE",
    "IS_GRANTABLE"
  )

  override def getUDTs(
      catalog: String,
      schemaPattern: String,
      typeNamePattern: String,
      types: Array[Int]
  ): ResultSet = empty(
    "TYPE_CAT",
    "TYPE_SCHEM",
    "TYPE_NAME",
    "CLASS_NAME",
    "DATA_TYPE:int",
    "REMARKS",
    "BASE_TYPE:int"
  )

  override def getSuperTypes(
      catalog: String,
      schemaPattern: String,
      typeNamePattern: String
  ): ResultSet = empty(
    "TYPE_CAT",
    "TYPE_SCHEM",
    "TYPE_NAME",
    "SUPERTYPE_CAT",
    "SUPERTYPE_SCHEM",
    "SUPERTYPE_NAME"
  )

  override def getSuperTables(
      catalog: String,
      schemaPattern: String,
      tableNamePattern: String
  ): ResultSet = empty("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "SUPERTABLE_NAME")

  override def getAttributes(
      catalog: String,
      schemaPattern: String,
      typeNamePattern: String,
      attributeNamePattern: String
  ): ResultSet = empty(
    "TYPE_CAT",
    "TYPE_SCHEM",
    "TYPE_NAME",
    "ATTR_NAME",
    "DATA_TYPE:int",
    "ATTR_TYPE_NAME",
    "ATTR_SIZE:int",
    "DECIMAL_DIGITS:int",
    "NUM_PREC_RADIX:int",
    "NULLABLE:int",
    "REMARKS",
    "ATTR_DEF",
    "SQL_DATA_TYPE:int",
    "SQL_DATETIME_SUB:int",
    "CHAR_OCTET_LENGTH:int",
    "ORDINAL_POSITION:int",
    "IS_NULLABLE",
    "SCOPE_CATALOG",
    "SCOPE_SCHEMA",
    "SCOPE_TABLE",
    "SOURCE_DATA_TYPE:short"
  )

  override def getPseudoColumns(
      catalog: String,
      schemaPattern: String,
      tableNamePattern: String,
      columnNamePattern: String
  ): ResultSet = empty(
    "TABLE_CAT",
    "TABLE_SCHEM",
    "TABLE_NAME",
    "COLUMN_NAME",
    "DATA_TYPE:int",
    "COLUMN_SIZE:int",
    "DECIMAL_DIGITS:int",
    "NUM_PREC_RADIX:int",
    "COLUMN_USAGE",
    "REMARKS",
    "CHAR_OCTET_LENGTH:int",
    "IS_NULLABLE"
  )

  override def getClientInfoProperties: ResultSet = empty(
    "NAME",
    "MAX_LEN:int",
    "DEFAULT_VALUE",
    "DESCRIPTION"
  )

  // SQL support

  override def getIdentifierQuoteString: String = "\""
  override def getSQLKeywords: String           = ""
  override def getNumericFunctions: String      = ""
  override def getStringFunctions: String       = ""
  override def getSystemFunctions: String       = ""
  override def getTimeDateFunctions: String     = ""
  override def getSearchStringEscape: String    = "\\"
  override def getExtraNameCharacters: String   = ""
  override def getCatalogTerm: String           = "catalog"
  override def getSchemaTerm: String            = "schema"
  override def getProcedureTerm: String         = "procedure"
  override def getCatalogSeparator: String      = "."
  override def isCatalogAtStart: Boolean        = true

  override def allProceduresAreCallable: Boolean                      = false
  override def allTablesAreSelectable: Boolean                        = true
  override def nullsAreSortedHigh: Boolean                            = false
  override def nullsAreSortedLow: Boolean                             = false
  override def nullsAreSortedAtStart: Boolean                         = false
  override def nullsAreSortedAtEnd: Boolean                           = true
  override def supportsMixedCaseIdentifiers: Boolean                  = false
  override def storesUpperCaseIdentifiers: Boolean                    = false
  override def storesLowerCaseIdentifiers: Boolean                    = true
  override def storesMixedCaseIdentifiers: Boolean                    = false
  override def supportsMixedCaseQuotedIdentifiers: Boolean            = true
  override def storesUpperCaseQuotedIdentifiers: Boolean              = false
  override def storesLowerCaseQuotedIdentifiers: Boolean              = false
  override def storesMixedCaseQuotedIdentifiers: Boolean              = true
  override def supportsAlterTableWithAddColumn: Boolean               = false
  override def supportsAlterTableWithDropColumn: Boolean              = false
  override def supportsColumnAliasing: Boolean                        = true
  override def nullPlusNonNullIsNull: Boolean                         = true
  override def supportsConvert: Boolean                               = false
  override def supportsConvert(fromType: Int, toType: Int): Boolean   = false
  override def supportsTableCorrelationNames: Boolean                 = true
  override def supportsDifferentTableCorrelationNames: Boolean        = false
  override def supportsExpressionsInOrderBy: Boolean                  = true
  override def supportsOrderByUnrelated: Boolean                      = true
  override def supportsGroupBy: Boolean                               = true
  override def supportsGroupByUnrelated: Boolean                      = true
  override def supportsGroupByBeyondSelect: Boolean                   = true
  override def supportsLikeEscapeClause: Boolean                      = true
  override def supportsMultipleResultSets: Boolean                    = false
  override def supportsMultipleTransactions: Boolean                  = false
  override def supportsNonNullableColumns: Boolean                    = false
  override def supportsMinimumSQLGrammar: Boolean                     = true
  override def supportsCoreSQLGrammar: Boolean                        = false
  override def supportsExtendedSQLGrammar: Boolean                    = false
  override def supportsANSI92EntryLevelSQL: Boolean                   = true
  override def supportsANSI92IntermediateSQL: Boolean                 = false
  override def supportsANSI92FullSQL: Boolean                         = false
  override def supportsIntegrityEnhancementFacility: Boolean          = false
  override def supportsOuterJoins: Boolean                            = true
  override def supportsFullOuterJoins: Boolean                        = true
  override def supportsLimitedOuterJoins: Boolean                     = true
  override def supportsSchemasInDataManipulation: Boolean             = false
  override def supportsSchemasInProcedureCalls: Boolean               = false
  override def supportsSchemasInTableDefinitions: Boolean             = false
  override def supportsSchemasInIndexDefinitions: Boolean             = false
  override def supportsSchemasInPrivilegeDefinitions: Boolean         = false
  override def supportsCatalogsInDataManipulation: Boolean            = false
  override def supportsCatalogsInProcedureCalls: Boolean              = false
  override def supportsCatalogsInTableDefinitions: Boolean            = false
  override def supportsCatalogsInIndexDefinitions: Boolean            = false
  override def supportsCatalogsInPrivilegeDefinitions: Boolean        = false
  override def supportsPositionedDelete: Boolean                      = false
  override def supportsPositionedUpdate: Boolean                      = false
  override def supportsSelectForUpdate: Boolean                       = false
  override def supportsStoredProcedures: Boolean                      = false
  override def supportsSubqueriesInComparisons: Boolean               = true
  override def supportsSubqueriesInExists: Boolean                    = true
  override def supportsSubqueriesInIns: Boolean                       = true
  override def supportsSubqueriesInQuantifieds: Boolean               = false
  override def supportsCorrelatedSubqueries: Boolean                  = true
  override def supportsUnion: Boolean                                 = true
  override def supportsUnionAll: Boolean                              = true
  override def supportsOpenCursorsAcrossCommit: Boolean               = false
  override def supportsOpenCursorsAcrossRollback: Boolean             = false
  override def supportsOpenStatementsAcrossCommit: Boolean            = true
  override def supportsOpenStatementsAcrossRollback: Boolean          = true
  override def getMaxBinaryLiteralLength: Int                         = 0
  override def getMaxCharLiteralLength: Int                           = 0
  override def getMaxColumnNameLength: Int                            = 0
  override def getMaxColumnsInGroupBy: Int                            = 0
  override def getMaxColumnsInIndex: Int                              = 0
  override def getMaxColumnsInOrderBy: Int                            = 0
  override def getMaxColumnsInSelect: Int                             = 0
  override def getMaxColumnsInTable: Int                              = 0
  override def getMaxConnections: Int                                 = 0
  override def getMaxCursorNameLength: Int                            = 0
  override def getMaxIndexLength: Int                                 = 0
  override def getMaxSchemaNameLength: Int                            = 0
  override def getMaxProcedureNameLength: Int                         = 0
  override def getMaxCatalogNameLength: Int                           = 0
  override def getMaxRowSize: Int                                     = 0
  override def doesMaxRowSizeIncludeBlobs: Boolean                    = false
  override def getMaxStatementLength: Int                             = 0
  override def getMaxStatements: Int                                  = 0
  override def getMaxTableNameLength: Int                             = 0
  override def getMaxTablesInSelect: Int                              = 0
  override def getMaxUserNameLength: Int                              = 0
  override def getDefaultTransactionIsolation: Int                    = Connection.TRANSACTION_NONE
  override def supportsTransactions: Boolean                          = false
  override def supportsTransactionIsolationLevel(level: Int): Boolean =
    level == Connection.TRANSACTION_NONE

  override def supportsDataDefinitionAndDataManipulationTransactions: Boolean = false
  override def supportsDataManipulationTransactionsOnly: Boolean              = false
  override def dataDefinitionCausesTransactionCommit: Boolean                 = false
  override def dataDefinitionIgnoredInTransactions: Boolean                   = false
  override def supportsResultSetType(tpe: Int): Boolean = tpe == ResultSet.TYPE_FORWARD_ONLY
  override def supportsResultSetConcurrency(tpe: Int, concurrency: Int): Boolean =
    tpe == ResultSet.TYPE_FORWARD_ONLY && concurrency == ResultSet.CONCUR_READ_ONLY

  override def ownUpdatesAreVisible(tpe: Int): Boolean                 = false
  override def ownDeletesAreVisible(tpe: Int): Boolean                 = false
  override def ownInsertsAreVisible(tpe: Int): Boolean                 = false
  override def othersUpdatesAreVisible(tpe: Int): Boolean              = false
  override def othersDeletesAreVisible(tpe: Int): Boolean              = false
  override def othersInsertsAreVisible(tpe: Int): Boolean              = false
  override def updatesAreDetected(tpe: Int): Boolean                   = false
  override def deletesAreDetected(tpe: Int): Boolean                   = false
  override def insertsAreDetected(tpe: Int): Boolean                   = false
  override def supportsBatchUpdates: Boolean                           = true
  override def supportsSavepoints: Boolean                             = false
  override def supportsNamedParameters: Boolean                        = false
  override def supportsMultipleOpenResults: Boolean                    = false
  override def supportsGetGeneratedKeys: Boolean                       = false
  override def supportsResultSetHoldability(holdability: Int): Boolean =
    holdability == ResultSet.CLOSE_CURSORS_AT_COMMIT

  override def getResultSetHoldability: Int                    = ResultSet.CLOSE_CURSORS_AT_COMMIT
  override def locatorsUpdateCopy: Boolean                     = false
  override def supportsStatementPooling: Boolean               = false
  override def getRowIdLifetime: RowIdLifetime                 = RowIdLifetime.ROWID_UNSUPPORTED
  override def supportsStoredFunctionsUsingCallSyntax: Boolean = false
  override def autoCommitFailureClosesAllResultSets: Boolean   = false
  override def generatedKeyAlwaysReturned: Boolean             = false

end WvletDatabaseMetaData

object WvletDatabaseMetaData:
  /**
    * Whether `name` matches a JDBC search pattern (`%` any characters, `_` one character, `\`
    * escapes). A null pattern matches every name. Names are compared case-insensitively, since
    * tools may upper-case them
    */
  def matches(pattern: String | Null, name: String): Boolean =
    if pattern == null then
      true
    else
      val p = pattern.asInstanceOf[String]
      val b = StringBuilder()
      var i = 0
      while i < p.length do
        p.charAt(i) match
          case '\\' if i + 1 < p.length =>
            b.append(java.util.regex.Pattern.quote(p.charAt(i + 1).toString))
            i += 1
          case '%' =>
            b.append(".*")
          case '_' =>
            b.append(".")
          case c =>
            b.append(java.util.regex.Pattern.quote(c.toString))
        i += 1
      java
        .util
        .regex
        .Pattern
        .compile(
          b.toString,
          java.util.regex.Pattern.CASE_INSENSITIVE | java.util.regex.Pattern.DOTALL
        )
        .matcher(name)
        .matches()

  /** An empty result set of columns `NAME` (string) or `NAME:type` */
  private def empty(columns: String*): ResultSet = WvletResultSet.of(
    columns.map { c =>
      c.split(":", 2) match
        case Array(n, t) =>
          n -> t
        case _ =>
          c -> "string"
    },
    Nil
  )

  private val tableColumns = Seq(
    "TABLE_CAT"                 -> "string",
    "TABLE_SCHEM"               -> "string",
    "TABLE_NAME"                -> "string",
    "TABLE_TYPE"                -> "string",
    "REMARKS"                   -> "string",
    "TYPE_CAT"                  -> "string",
    "TYPE_SCHEM"                -> "string",
    "TYPE_NAME"                 -> "string",
    "SELF_REFERENCING_COL_NAME" -> "string",
    "REF_GENERATION"            -> "string"
  )

  private val columnColumns = Seq(
    "TABLE_CAT"          -> "string",
    "TABLE_SCHEM"        -> "string",
    "TABLE_NAME"         -> "string",
    "COLUMN_NAME"        -> "string",
    "DATA_TYPE"          -> "int",
    "TYPE_NAME"          -> "string",
    "COLUMN_SIZE"        -> "int",
    "BUFFER_LENGTH"      -> "int",
    "DECIMAL_DIGITS"     -> "int",
    "NUM_PREC_RADIX"     -> "int",
    "NULLABLE"           -> "int",
    "REMARKS"            -> "string",
    "COLUMN_DEF"         -> "string",
    "SQL_DATA_TYPE"      -> "int",
    "SQL_DATETIME_SUB"   -> "int",
    "CHAR_OCTET_LENGTH"  -> "int",
    "ORDINAL_POSITION"   -> "int",
    "IS_NULLABLE"        -> "string",
    "SCOPE_CATALOG"      -> "string",
    "SCOPE_SCHEMA"       -> "string",
    "SCOPE_TABLE"        -> "string",
    "SOURCE_DATA_TYPE"   -> "short",
    "IS_AUTOINCREMENT"   -> "string",
    "IS_GENERATEDCOLUMN" -> "string"
  )

  private val typeInfoNames = Seq(
    "boolean",
    "byte",
    "short",
    "int",
    "long",
    "float",
    "double",
    "decimal",
    "string",
    "date",
    "timestamp",
    "binary",
    "array"
  )

  private val typeInfoColumns = Seq(
    "TYPE_NAME"          -> "string",
    "DATA_TYPE"          -> "int",
    "PRECISION"          -> "int",
    "LITERAL_PREFIX"     -> "string",
    "LITERAL_SUFFIX"     -> "string",
    "CREATE_PARAMS"      -> "string",
    "NULLABLE"           -> "short",
    "CASE_SENSITIVE"     -> "boolean",
    "SEARCHABLE"         -> "short",
    "UNSIGNED_ATTRIBUTE" -> "boolean",
    "FIXED_PREC_SCALE"   -> "boolean",
    "AUTO_INCREMENT"     -> "boolean",
    "LOCAL_TYPE_NAME"    -> "string",
    "MINIMUM_SCALE"      -> "short",
    "MAXIMUM_SCALE"      -> "short",
    "SQL_DATA_TYPE"      -> "int",
    "SQL_DATETIME_SUB"   -> "int",
    "NUM_PREC_RADIX"     -> "int"
  )

end WvletDatabaseMetaData
