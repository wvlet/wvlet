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
package wvlet.lang.oltp.pg

/** The SQLSTATE codes this front end reports, as PostgreSQL defines them */
enum SqlState(val code: String):
  case Warning                    extends SqlState("01000")
  case FeatureNotSupported        extends SqlState("0A000")
  case ProtocolViolation          extends SqlState("08P01")
  case InvalidTextRepresentation  extends SqlState("22P02")
  case NumericValueOutOfRange     extends SqlState("22003")
  case DivisionByZero             extends SqlState("22012")
  case NotNullViolation           extends SqlState("23502")
  case UniqueViolation            extends SqlState("23505")
  case InFailedTransaction        extends SqlState("25P02")
  case InvalidStatementName       extends SqlState("26000")
  case InvalidCursorName          extends SqlState("34000")
  case DuplicateCursor            extends SqlState("42P03")
  case DuplicatePreparedStatement extends SqlState("42P05")
  case InvalidPassword            extends SqlState("28P01")
  case InvalidAuthorization       extends SqlState("28000")
  case SerializationFailure       extends SqlState("40001")
  case SyntaxError                extends SqlState("42601")
  case UndefinedColumn            extends SqlState("42703")
  case DuplicateColumn            extends SqlState("42701")
  case UndefinedTable             extends SqlState("42P01")
  case UndefinedParameter         extends SqlState("42P02")
  case DatatypeMismatch           extends SqlState("42804")
  case TooManyConnections         extends SqlState("53300")
  case InternalError              extends SqlState("XX000")

/**
  * An error sent to the client as an ErrorResponse. The wire contract is the SQLSTATE, which
  * drivers and retry loops match on, so this carries one instead of a StatusCode.
  */
class PgError(val state: SqlState, message: String, val severity: String = "ERROR")
    extends Exception(message)
