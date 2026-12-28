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
package wvlet.lang.connector.hive

import wvlet.lang.model.DataType

import scala.util.Try

/** Reads the type names of Hive, such as `struct<a:int,b:array<string>>` */
object HiveTypes:
  /** The type of a column in JDBC's metadata, which tells the sizes apart from the name */
  def columnType(name: String, size: Int, digits: Int): DataType =
    Option(name).map(_.trim.toLowerCase) match
      case Some("decimal") =>
        typeOf(s"decimal(${size},${digits})")
      case Some(n @ ("char" | "varchar")) =>
        typeOf(s"${n}(${size})")
      case _ =>
        typeOf(name)

  /** The type of a type name, or `any` for a type that Wvlet has no name for */
  def typeOf(name: String): DataType =
    if Option(name).forall(_.isBlank) then
      DataType.AnyType
    else
      Try(DataType.parse(toWvlet(name.trim))).getOrElse(DataType.AnyType)

  /** The same type in the form that DuckDB and Trino write: `struct("a" int,"b" array(string))` */
  private[hive] def toWvlet(name: String): String =
    val lower = name.toLowerCase
    if lower == "timestamp with local time zone" || lower == "timestamplocaltz" then
      "timestamp with time zone"
    else
      splitArgs(name) match
        case None =>
          name
        case Some(("struct", fields)) =>
          fields
            .map { f =>
              val i = f.indexOf(':')
              s"\"${f.take(i).trim}\" ${toWvlet(f.drop(i + 1).trim)}"
            }
            .mkString("struct(", ",", ")")
        case Some((generic, args)) =>
          args.map(a => toWvlet(a.trim)).mkString(s"${generic}(", ",", ")")

  /** `array<int>` as `array` and its arguments. None for a type without `<` */
  private def splitArgs(name: String): Option[(String, List[String])] =
    val open = name.indexOf('<')
    if open < 0 || !name.endsWith(">") then
      None
    else
      val args  = List.newBuilder[String]
      val body  = name.substring(open + 1, name.length - 1)
      var depth = 0
      var start = 0
      for (c, i) <- body.zipWithIndex do
        c match
          case '<' | '(' =>
            depth += 1
          case '>' | ')' =>
            depth -= 1
          case ',' if depth == 0 =>
            args += body.substring(start, i)
            start = i + 1
          case _ =>
      args += body.substring(start)
      Some((name.take(open).trim.toLowerCase, args.result()))

end HiveTypes
