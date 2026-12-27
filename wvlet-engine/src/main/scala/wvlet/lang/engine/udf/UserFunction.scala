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
import wvlet.lang.compiler.parser.WvletToken
import wvlet.lang.engine.vector.*
import wvlet.lang.model.DataType

/**
  * A parameter of a user-defined function, or a column a table function returns: a name and a Wvlet
  * type name (`string`, `long`, `double`, ...)
  */
case class UserFunctionParam(name: String, typeName: String):
  /** The engine type of the values */
  def ptype: PType = PType.fromDataType(DataType.getPrimitiveType(typeName))

/**
  * A function that a host application registers on an engine session, so that queries call it like
  * a built-in function. The engine calls it once per batch of rows, with one vector per argument,
  * possibly from several threads at once, so an implementation must be thread-safe.
  *
  * A scalar function ([[UserScalarFunction]]) returns one value per row; a table function
  * ([[UserTableFunction]]) returns any number of rows per input row and is applied with `apply
  * f(args)`. Calls run only on the Wvlet engine, and optimizers treat them as opaque: a call is
  * never evaluated at plan time, and a filter over its result is never moved below it.
  */
sealed trait UserFunction:
  /** The name queries call the function by */
  def name: String

  /** The parameters, in order */
  def params: Seq[UserFunctionParam]

  /**
    * Whether the function returns the same result for the same arguments. Only then may the engine
    * compute two identical calls of one query once
    */
  def deterministic: Boolean = false

  /** The Wvlet declaration of the function, which the compiler types calls with */
  def declaration: String

  protected def paramText: String = params.map(p => s"${p.name}: ${p.typeName}").mkString(", ")

/** A user-defined function returning one value per row */
trait UserScalarFunction extends UserFunction:
  /** The Wvlet type name of the values the function returns */
  def returnType: String

  /**
    * The values for `rows` rows, one vector per argument: a vector of `rows` values of
    * [[returnType]]
    */
  def eval(args: IndexedSeq[Vec], rows: Int): Vec

  override def declaration: String = s"def ${name}(${paramText}): ${returnType} = native"

/** A user-defined function returning rows for each input row, applied with `apply f(args)` */
trait UserTableFunction extends UserFunction:
  /** The columns of the rows the function returns */
  def columns: Seq[UserFunctionParam]

  /** The rows for `rows` input rows, one vector per argument */
  def eval(args: IndexedSeq[Vec], rows: Int): UserTableFunction.Rows

  override def declaration: String =
    val cols = columns.map(c => s"${c.name}: ${c.typeName}").mkString(", ")
    s"def ${name}(${paramText}): (${cols}) = native"

object UserTableFunction:
  /**
    * The rows a table function returns for a batch: row `i` of `columns` belongs to input row
    * `inputRows(i)`. Input rows must be in ascending order, and an input row without output rows is
    * left out
    */
  case class Rows(inputRows: Array[Int], columns: IndexedSeq[Vec]):
    def size: Int = inputRows.length

object UserFunction:

  private def params(ps: Seq[(String, String)]): Seq[UserFunctionParam] = ps.map((n, t) =>
    UserFunctionParam(n, t)
  )

  /**
    * A scalar function over vectors
    *
    * @param params
    *   (name, Wvlet type name) pairs
    */
  def scalar(
      name: String,
      params: Seq[(String, String)],
      returnType: String,
      deterministic: Boolean = false
  )(f: (IndexedSeq[Vec], Int) => Vec): UserScalarFunction =
    val (n, ps, rt, d) = (name, UserFunction.params(params), returnType, deterministic)
    new UserScalarFunction:
      override def name: String                                = n
      override def params: Seq[UserFunctionParam]              = ps
      override def returnType: String                          = rt
      override def deterministic: Boolean                      = d
      override def eval(args: IndexedSeq[Vec], rows: Int): Vec = f(args, rows)

  /**
    * A scalar function over one row at a time. Arguments are engine values (Vec.get), NULL as
    * `null`; the result is converted to the return type, and `null` is NULL. A date result may also
    * be a java.time.LocalDate, and a timestamp a java.time.LocalDateTime (UTC, on the JVM)
    */
  def scalarRows(
      name: String,
      params: Seq[(String, String)],
      returnType: String,
      deterministic: Boolean = false
  )(f: IndexedSeq[Any] => Any): UserScalarFunction =
    val t = UserFunctionParam("", returnType).ptype
    scalar(name, params, returnType, deterministic) { (args, rows) =>
      val out = VecBuilder(t, rows)
      var i   = 0
      while i < rows do
        val v = f(args.map(_.get(i)))
        if v == null then
          out.addNull()
        else
          out.add(resultOf(name, v, t))
        i += 1
      out.result()
    }

  /** A table function over vectors */
  def table(
      name: String,
      params: Seq[(String, String)],
      columns: Seq[(String, String)],
      deterministic: Boolean = false
  )(f: (IndexedSeq[Vec], Int) => UserTableFunction.Rows): UserTableFunction =
    val (n, ps, cs, d) =
      (name, UserFunction.params(params), UserFunction.params(columns), deterministic)
    new UserTableFunction:
      override def name: String                                                   = n
      override def params: Seq[UserFunctionParam]                                 = ps
      override def columns: Seq[UserFunctionParam]                                = cs
      override def deterministic: Boolean                                         = d
      override def eval(args: IndexedSeq[Vec], rows: Int): UserTableFunction.Rows = f(args, rows)

  /**
    * A table function over one row at a time: the rows (one value per column) for one input row's
    * arguments, given as [[scalarRows]] gives them
    */
  def tableRows(
      name: String,
      params: Seq[(String, String)],
      columns: Seq[(String, String)],
      deterministic: Boolean = false
  )(f: IndexedSeq[Any] => Iterable[IndexedSeq[Any]]): UserTableFunction =
    val types = UserFunction.params(columns).map(_.ptype).toIndexedSeq
    table(name, params, columns, deterministic) { (args, rows) =>
      val inputRows = Array.newBuilder[Int]
      val out       = types.map(t => VecBuilder(t, rows))
      var i         = 0
      while i < rows do
        f(args.map(_.get(i))).foreach { row =>
          if row.size != types.size then
            throw StatusCode
              .UDF_ERROR
              .newException(
                s"Table function ${name} returned a row of ${row.size} values for ${types
                    .size} columns"
              )
          inputRows += i
          var j = 0
          while j < types.size do
            val v = row(j)
            if v == null then
              out(j).addNull()
            else
              out(j).add(resultOf(name, v, types(j)))
            j += 1
        }
        i += 1
      UserTableFunction.Rows(inputRows.result(), out.map(_.result()))
    }

  end tableRows

  /**
    * Start declaring a function for Java and other hosts with lambdas: see [[UserFunctionBuilder]]
    */
  def define(name: String): UserFunctionBuilder = UserFunctionBuilder(name)

  private def javaParams(names: Array[String], types: Array[String]): Seq[(String, String)] =
    if names.length != types.length then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${names.length} parameter names for ${types.length} types")
    names.toSeq.zip(types.toSeq)

  /**
    * [[scalarRows]] for Java: `f` takes the arguments of one row (NULL as `null`) and returns its
    * value
    */
  def scalarRows(
      name: String,
      paramNames: Array[String],
      paramTypes: Array[String],
      returnType: String,
      deterministic: Boolean,
      f: java.util.function.Function[Array[Any], Any]
  ): UserScalarFunction =
    scalarRows(name, javaParams(paramNames, paramTypes), returnType, deterministic)(args =>
      f.apply(args.toArray)
    )

  /**
    * [[tableRows]] for Java: `f` takes the arguments of one row and returns its rows, each an array
    * of one value per column
    */
  def tableRows(
      name: String,
      paramNames: Array[String],
      paramTypes: Array[String],
      columnNames: Array[String],
      columnTypes: Array[String],
      deterministic: Boolean,
      f: java.util.function.Function[Array[Any], java.lang.Iterable[Array[Any]]]
  ): UserTableFunction =
    import scala.jdk.CollectionConverters.*
    tableRows(
      name,
      javaParams(paramNames, paramTypes),
      javaParams(columnNames, columnTypes),
      deterministic
    ) { args =>
      f.apply(args.toArray).asScala.map(_.toIndexedSeq)
    }

  /** Wvlet type names that user-defined functions take and return */
  val typeNames: Seq[String] = wvlet.lang.compiler.udf.UdfPolicy.typeNames

  private val namePattern = "[A-Za-z_][A-Za-z0-9_]*".r

  /**
    * Check a function's name, parameters, and types before it's registered
    *
    * @throws wvlet.lang.api.WvletLangException
    *   INVALID_ARGUMENT
    */
  private def resultOf(name: String, v: Any, t: PType): Any =
    try
      (t, v) match
        case (PType.Date, d: Int) =>
          d
        case (PType.Date, d: java.time.LocalDate) =>
          Math.toIntExact(d.toEpochDay)
        case (PType.Timestamp, us: Long) =>
          us
        case (PType.Timestamp, d: java.time.LocalDate) =>
          Math.multiplyExact(d.toEpochDay, 86400000000L)
        case (PType.Timestamp, _) if UdfTime.hostTimestampMicros(v).isDefined =>
          UdfTime.hostTimestampMicros(v).get
        case _ =>
          ValueOps.cast(v, PType.AnyT, t)
    catch
      case e: WvletLangException =>
        throw StatusCode
          .UDF_ERROR
          .newException(s"User-defined function ${name} returned ${v}: ${e.getMessage}", e)

  def validate(f: UserFunction): Unit =
    def invalid(msg: String): Nothing =
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid function ${f.name}: ${msg}")
    def checkName(kind: String, n: String): Unit =
      if !namePattern.matches(n) || WvletToken.keywords.exists(_.str == n.toLowerCase) then
        invalid(s"${kind} name '${n}' is not a plain identifier")
    def checkType(t: String): Unit =
      if !typeNames.contains(t) then
        invalid(s"type ${t} is not supported; use one of ${typeNames.mkString(", ")}")
    checkName("function", f.name)
    f.params
      .foreach { p =>
        checkName("parameter", p.name)
        checkType(p.typeName)
      }
    if f.params.map(_.name).distinct.size != f.params.size then
      invalid("parameter names repeat")
    f match
      case s: UserScalarFunction =>
        checkType(s.returnType)
      case t: UserTableFunction =>
        if t.columns.isEmpty then
          invalid("a table function returns one or more columns")
        t.columns
          .foreach { c =>
            checkName("column", c.name)
            checkType(c.typeName)
          }
        if t.columns.map(_.name).distinct.size != t.columns.size then
          invalid("column names repeat")

  end validate

end UserFunction
