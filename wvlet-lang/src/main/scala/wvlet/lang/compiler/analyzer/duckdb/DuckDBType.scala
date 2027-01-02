package wvlet.lang.compiler.analyzer.duckdb

import wvlet.lang.model.DataType

/**
  * Mirror of `enum DUCKDB_TYPE` from `duckdb.h`. Only the codes we map to wvlet types are named;
  * [[dataTypeOf]] gives `DataType.AnyType` for the others. For the bindings of Scala.js and Native.
  */
private[duckdb] object DuckDBType:
  inline val INVALID   = 0
  inline val BOOLEAN   = 1
  inline val TINYINT   = 2
  inline val SMALLINT  = 3
  inline val INTEGER   = 4
  inline val BIGINT    = 5
  inline val UTINYINT  = 6
  inline val USMALLINT = 7
  inline val UINTEGER  = 8
  inline val UBIGINT   = 9
  inline val FLOAT     = 10
  inline val DOUBLE    = 11
  inline val TIMESTAMP = 12
  inline val DATE      = 13
  inline val TIME      = 14
  inline val INTERVAL  = 15
  inline val HUGEINT   = 16
  inline val VARCHAR   = 17
  inline val BLOB      = 18
  inline val DECIMAL   = 19

  /**
    * The data type of a column with type code `t`, parsed from its name as the JVM does with the
    * names of JDBC
    */
  def dataTypeOf(t: Int): DataType =
    val name =
      t match
        case BOOLEAN =>
          "boolean"
        case TINYINT | UTINYINT =>
          "tinyint"
        case SMALLINT | USMALLINT =>
          "smallint"
        case INTEGER | UINTEGER =>
          "integer"
        case BIGINT | UBIGINT =>
          "bigint"
        case FLOAT =>
          "real"
        case DOUBLE =>
          "double"
        case VARCHAR =>
          "varchar"
        case DATE =>
          "date"
        case TIMESTAMP =>
          "timestamp"
        case _ =>
          "any"
    DataType.parse(name)

end DuckDBType
