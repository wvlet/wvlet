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

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.model.expr.DoubleLiteral
import wvlet.lang.model.expr.FalseLiteral
import wvlet.lang.model.expr.Literal
import wvlet.lang.model.expr.LongLiteral
import wvlet.lang.model.expr.StringLiteral
import wvlet.lang.model.expr.TrueLiteral
import wvlet.uni.json.JSON.*

/** The value of a project variable. Its type is the type of the default in `wvlet.json` */
enum VariableValue(val typeName: String):
  case Text(value: String)   extends VariableValue("string")
  case Integer(value: Long)  extends VariableValue("integer")
  case Number(value: Double) extends VariableValue("number")
  case Bool(value: Boolean)  extends VariableValue("boolean")

  /** The value as an expression at `span` */
  def toLiteral(span: Span): Literal =
    this match
      case Text(v) =>
        StringLiteral.fromString(v, span)
      case Integer(v) =>
        LongLiteral(v, v.toString, span)
      case Number(v) =>
        DoubleLiteral(v, v.toString, span)
      case Bool(true) =>
        TrueLiteral(span)
      case Bool(false) =>
        FalseLiteral(span)

  /** The value that `text` gives to a variable of this type, or None when it has another type */
  def parse(text: String): Option[VariableValue] =
    this match
      case _: Text =>
        Some(Text(text))
      case _: Integer =>
        text.toLongOption.map(Integer(_))
      case _: Number =>
        text.toDoubleOption.filter(_.isFinite).map(Number(_))
      case _: Bool =>
        text.toBooleanOption.map(Bool(_))

end VariableValue

object VariableValue:
  /** The value of a JSON scalar, or None for null, arrays, and objects */
  def of(v: JSONValue): Option[VariableValue] =
    v match
      case JSONString(s) =>
        Some(Text(s))
      case JSONLong(n) =>
        Some(Integer(n))
      case JSONDouble(d) =>
        Some(Number(d))
      case JSONBoolean(b) =>
        Some(Bool(b))
      case _ =>
        None

/** The variables of a project, in the order `wvlet.json` declares them */
case class ProjectVariables(values: List[(String, VariableValue)] = Nil):
  def isEmpty: Boolean                         = values.isEmpty
  def get(name: String): Option[VariableValue] = values.find(_._1 == name).map(_._2)

  /** What the project declares, for errors about a name it doesn't */
  def describe: String =
    if values.isEmpty then
      s"No variable is declared in the vars of ${WvletProject.ManifestFileName}"
    else
      s"Variables in ${WvletProject.ManifestFileName}: ${values.map(_._1).mkString(", ")}"

  /** The variables with the given values, as `--var` writes them. Each must have a default */
  def withOverrides(overrides: Map[String, String]): ProjectVariables =
    def invalid(msg: String) = StatusCode.INVALID_ARGUMENT.newException(msg)
    overrides
      .keys
      .find(get(_).isEmpty)
      .foreach { name =>
        throw invalid(s"Unknown variable '${name}'. ${describe}")
      }
    ProjectVariables(
      values.map { (name, default) =>
        name ->
          overrides
            .get(name)
            .map { text =>
              default
                .parse(text)
                .getOrElse(
                  throw invalid(
                    s"Variable '${name}' must be of type ${default
                        .typeName}, like its default in ${WvletProject.ManifestFileName}: '${text}'"
                  )
                )
            }
            .getOrElse(default)
      }
    )

end ProjectVariables

object ProjectVariables:
  val empty: ProjectVariables = ProjectVariables()

  /** Reads `name=value` settings, of which the last one for a name wins */
  def parseOverrides(settings: Seq[String]): Map[String, String] =
    settings
      .map { s =>
        s.indexOf('=') match
          case i if i > 0 =>
            s.substring(0, i).trim -> s.substring(i + 1)
          case _ =>
            throw StatusCode.INVALID_ARGUMENT.newException(s"--var needs name=value: '${s}'")
      }
      .toMap
