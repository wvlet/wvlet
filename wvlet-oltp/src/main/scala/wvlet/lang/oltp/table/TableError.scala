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
package wvlet.lang.oltp.table

/** SQLSTATE codes, as PostgreSQL defines them, of errors in table DDL and values */
enum SqlState(val code: String):
  case FeatureNotSupported       extends SqlState("0A000")
  case InvalidTextRepresentation extends SqlState("22P02")
  case NumericValueOutOfRange    extends SqlState("22003")
  case SyntaxError               extends SqlState("42601")
  case UndefinedColumn           extends SqlState("42703")
  case DuplicateColumn           extends SqlState("42701")
  case UndefinedTable            extends SqlState("42P01")
  case DatatypeMismatch          extends SqlState("42804")
  case InternalError             extends SqlState("XX000")

/**
  * An error in table DDL or a value, with its SQLSTATE. `OltpConnector` turns it into a
  * WvletLangException.
  */
class TableError(val state: SqlState, message: String) extends Exception(message)
