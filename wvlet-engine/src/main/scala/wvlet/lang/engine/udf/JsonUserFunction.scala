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
package wvlet.lang.engine.udf

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

/**
  * User-defined functions whose host speaks JSON: the C API's callbacks
  * (`wvlet_engine_create_function`) and the bindings over it. A function is declared by a JSON spec
  * and computes a batch from a JSON text, returning a JSON text.
  *
  * Spec: `{"name":"f","params":[{"name":"x","type":"string"}],"returns":"double"}` for a scalar
  * function, or `"columns":[{"name":"c","type":"long"}, ...]` instead of `returns` for a table
  * function; `"deterministic":true` is optional.
  *
  * Batch: `{"size":3,"columns":[[...],[...]]}`, one array of `size` values per parameter. A scalar
  * function answers a JSON array of `size` values; a table function answers
  * `{"inputRows":[0,0,2],"columns":[[...],...]}`, where output row `i` belongs to input row
  * `inputRows(i)` (ascending). Values are encoded as for script functions ([[ScriptRows]]): NULL is
  * `null`, NaN and infinities are strings, dates and timestamps are strings in the engine's text
  * form, and strings convert to the declared type.
  */
object JsonUserFunction:

  private val kind = "User-defined function"

  /**
    * A function declaration read from a JSON spec: `returns` for a scalar function, or `columns`
    * for a table function
    */
  case class Spec(
      name: String,
      params: Seq[(String, String)],
      returns: Option[String],
      columns: Option[Seq[(String, String)]],
      deterministic: Boolean
  )

  /**
    * Read a JSON spec
    *
    * @throws WvletLangException
    *   INVALID_ARGUMENT when the spec is not valid
    */
  def parseSpec(specJson: String): Spec =
    val spec =
      try
        JSON.parse(specJson)
      catch
        case e: Exception =>
          throw invalid(s"not a JSON object: ${e.getMessage}")
    val fields =
      spec match
        case o: JSONObject =>
          o.v.toMap
        case _ =>
          throw invalid("not a JSON object")
    def string(key: String): Option[String] = fields
      .get(key)
      .map {
        case s: JSONString =>
          s.v
        case other =>
          throw invalid(s"${key} must be a string: ${other.toJSON}")
      }
    def params(key: String): Option[Seq[(String, String)]] = fields
      .get(key)
      .map {
        case a: JSONArray =>
          a.v
            .map {
              case p: JSONObject =>
                val m = p.v.toMap
                (m.get("name"), m.get("type")) match
                  case (Some(n: JSONString), Some(t: JSONString)) =>
                    (n.v, t.v)
                  case _ =>
                    throw invalid(s"${key} entries need a name and a type: ${p.toJSON}")
              case other =>
                throw invalid(s"${key} entries must be objects: ${other.toJSON}")
            }
            .toSeq
        case other =>
          throw invalid(s"${key} must be an array: ${other.toJSON}")
      }
    val name          = string("name").getOrElse(throw invalid("no name"))
    val deterministic =
      fields.get("deterministic") match
        case Some(b: JSONBoolean) =>
          b.v
        case None | Some(_: JSONNull) =>
          false
        case Some(other) =>
          throw invalid(s"deterministic must be true or false: ${other.toJSON}")
    val returns = string("returns")
    val columns = params("columns")
    if returns.isDefined == columns.isDefined then
      throw invalid(s"function ${name} needs either returns or columns")
    Spec(name, params("params").getOrElse(Seq.empty), returns, columns, deterministic)

  end parseSpec

  /**
    * The function a JSON spec declares, computing each batch with `call` (batch JSON in, result
    * JSON out). `call` throws to fail the batch; its message becomes part of the UDF_ERROR
    *
    * @throws WvletLangException
    *   INVALID_ARGUMENT when the spec is not valid
    */
  def fromSpec(specJson: String)(call: String => String): UserFunction =
    val spec = parseSpec(specJson)
    spec.returns match
      case Some(returnType) =>
        scalar(spec.name, spec.params, returnType, spec.deterministic)(call)
      case None =>
        table(spec.name, spec.params, spec.columns.get, spec.deterministic)(call)

  /** A scalar function computing each batch with `call` */
  def scalar(
      name: String,
      params: Seq[(String, String)],
      returnType: String,
      deterministic: Boolean
  )(call: String => String): UserScalarFunction =
    lazy val ps = params.map((n, t) => UserFunctionParam(n, t))
    lazy val t  = UserFunctionParam("", returnType).ptype
    UserFunction.scalar(name, params, returnType, deterministic) { (args, rows) =>
      scalarResult(name, call(batchJson(ps, args, rows)), rows, t)
    }

  /** A table function computing each batch with `call` */
  def table(
      name: String,
      params: Seq[(String, String)],
      columns: Seq[(String, String)],
      deterministic: Boolean
  )(call: String => String): UserTableFunction =
    lazy val ps = params.map((n, t) => UserFunctionParam(n, t))
    lazy val cs = columns.map((n, t) => UserFunctionParam(n, t))
    UserFunction.table(name, params, columns, deterministic) { (args, rows) =>
      tableResult(name, call(batchJson(ps, args, rows)), rows, cs)
    }

  /** The batch JSON of `rows` rows of `args`, one vector per parameter */
  def batchJson(params: Seq[UserFunctionParam], args: IndexedSeq[Vec], rows: Int): String =
    val columns = params
      .indices
      .map { i =>
        val t = params(i).ptype
        JSONArray((0 until rows).map(r => ScriptRows.toJSON(args(i).get(r), t)).toIndexedSeq)
      }
    JSONObject(Seq("size" -> JSONLong(rows.toLong), "columns" -> JSONArray(columns))).toJSON

  /** The values of a scalar function's answer for `rows` rows */
  def scalarResult(name: String, json: String, rows: Int, t: PType): Vec =
    val values = arrayOf(name, parse(name, json), "a JSON array of values")
    if values.size != rows then
      throw error(name, s"${values.size} values for ${rows} rows")
    vecOf(name, values, t)

  /** The rows of a table function's answer for a batch of `rows` input rows */
  def tableResult(
      name: String,
      json: String,
      rows: Int,
      columns: Seq[UserFunctionParam]
  ): UserTableFunction.Rows =
    val fields =
      parse(name, json) match
        case o: JSONObject =>
          o.v.toMap
        case _ =>
          throw error(name, s"an answer that is not a JSON object: ${abbreviate(json)}")
    val inputRows =
      arrayOf(name, fields.getOrElse("inputRows", JSONNull()), "inputRows array")
        .map {
          case l: JSONLong if l.v >= 0 && l.v < rows =>
            l.v.toInt
          case other =>
            throw error(name, s"input row ${other.toJSON}, outside the ${rows} rows of the batch")
        }
        .toArray
    val cols = arrayOf(name, fields.getOrElse("columns", JSONNull()), "columns array")
    if cols.size != columns.size then
      throw error(name, s"${cols.size} columns for ${columns.size} columns")
    val vecs = columns
      .indices
      .map { j =>
        val t      = columns(j).ptype
        val values = arrayOf(name, cols(j), s"column ${columns(j).name} as an array")
        if values.size != inputRows.length then
          throw error(
            name,
            s"${values.size} values in column ${columns(j).name} for ${inputRows.length} rows"
          )
        vecOf(name, values, t)
      }
    UserTableFunction.Rows(inputRows, vecs)

  end tableResult

  private def vecOf(name: String, values: IndexedSeq[JSONValue], t: PType): Vec =
    val out = VecBuilder(t, values.size)
    values.foreach { v =>
      val x = ScriptRows.value(name, v, t, kind)
      if x == null then
        out.addNull()
      else
        out.add(x)
    }
    out.result()

  private def parse(name: String, json: String): JSONValue =
    try
      JSON.parse(json)
    catch
      case e: WvletLangException =>
        throw e
      case e: Exception =>
        throw error(name, s"an answer that is not JSON: ${abbreviate(json)}")

  private def arrayOf(name: String, v: JSONValue, what: String): IndexedSeq[JSONValue] =
    v match
      case a: JSONArray =>
        a.v.toIndexedSeq
      case other =>
        throw error(name, s"${abbreviate(other.toJSON)} instead of ${what}")

  private def abbreviate(s: String): String =
    if s.length > 200 then
      s"${s.take(200)}..."
    else
      s

  private def invalid(msg: String): WvletLangException = StatusCode
    .INVALID_ARGUMENT
    .newException(s"Invalid function spec: ${msg}")

  private def error(name: String, what: String): WvletLangException = StatusCode
    .UDF_ERROR
    .newException(s"${kind} ${name} returned ${what}")

end JsonUserFunction
