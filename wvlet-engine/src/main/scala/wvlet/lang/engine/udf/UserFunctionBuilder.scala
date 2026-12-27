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
import wvlet.lang.engine.vector.*

import java.time.LocalDate

/** A row function of no arguments, for [[UserFunctionBuilder.scalar]] */
trait UdfFunction0[R]:
  def apply(): R

/** A row function of one argument, for [[UserFunctionBuilder.scalar]] */
trait UdfFunction1[A, R]:
  def apply(a: A): R

/** A row function of two arguments, for [[UserFunctionBuilder.scalar]] */
trait UdfFunction2[A, B, R]:
  def apply(a: A, b: B): R

/** A row function of three arguments, for [[UserFunctionBuilder.scalar]] */
trait UdfFunction3[A, B, C, R]:
  def apply(a: A, b: B, c: C): R

/** A row function of four arguments, for [[UserFunctionBuilder.scalar]] */
trait UdfFunction4[A, B, C, D, R]:
  def apply(a: A, b: B, c: C, d: D): R

/** A batch function over column vectors, for [[UserFunctionBuilder.scalarBatch]] */
trait UdfBatchFunction:
  /** One vector of `rows` values of the return type, from one vector per argument */
  def apply(args: Array[Vec], rows: Int): Vec

/** A batch table function over column vectors, for [[UserFunctionBuilder.tableBatch]] */
trait UdfTableBatchFunction:
  def apply(args: Array[Vec], rows: Int): UserTableFunction.Rows

/**
  * A Java-friendly way to declare a user-defined function, started with `UserFunction.define`:
  *
  * {{{
  * UserFunction.define("plus_one").param("x", "long").deterministic()
  *     .scalar("long", (Long x) -> x + 1);
  * UserFunction.define("tokens").param("text", "string")
  *     .table("token: string, pos: int", (String text) -> List.of(new Object[] {text, 0}));
  * }}}
  *
  * Row functions get one argument per parameter, typed by the parameter's type: Boolean, Integer
  * (int), Long (long), Double, String, java.time.LocalDate (date), and java.time.LocalDateTime
  * (timestamp, UTC, on the JVM), and `null` for NULL. They return a value of the result type (those
  * classes, or another value that converts to it) or `null`. A table function returns the rows of
  * one input row, each an array of one value per column.
  */
case class UserFunctionBuilder(
    name: String,
    params: Seq[UserFunctionParam] = Seq.empty,
    isDeterministic: Boolean = false
):
  /** Add a parameter of a Wvlet type (`boolean`, `int`, `long`, `double`, `string`, ...) */
  def param(paramName: String, typeName: String): UserFunctionBuilder = copy(params =
    params :+ UserFunctionParam(paramName, typeName)
  )

  /** Add parameters given as `"name: type, ..."` */
  def params(spec: String): UserFunctionBuilder = copy(params =
    params ++ UserFunctionBuilder.parse(spec)
  )

  /** Declare that equal arguments always give equal results */
  def deterministic(): UserFunctionBuilder = copy(isDeterministic = true)

  private def pairs(ps: Seq[UserFunctionParam]): Seq[(String, String)] = ps.map(p =>
    (p.name, p.typeName)
  )

  private def checkArity(n: Int): Unit =
    if n != params.size then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Invalid function ${name}: a function of ${n} arguments for ${params.size} parameters"
        )

  private def rowFunction(n: Int, returnType: String)(f: Array[AnyRef] => Any): UserScalarFunction =
    checkArity(n)
    val toJava = params.map(p => UserFunctionBuilder.toJava(p.ptype)).toArray
    UserFunction.scalarRows(name, pairs(params), returnType, isDeterministic) { args =>
      val a = new Array[AnyRef](args.size)
      var i = 0
      while i < a.length do
        a(i) = toJava(i)(args(i))
        i += 1
      f(a)
    }

  /** A scalar function of no arguments */
  def scalar[R](returnType: String, f: UdfFunction0[R]): UserScalarFunction =
    rowFunction(0, returnType)(_ => f.apply())

  /** A scalar function of one argument */
  def scalar[A, R](returnType: String, f: UdfFunction1[A, R]): UserScalarFunction =
    rowFunction(1, returnType)(a => f.apply(a(0).asInstanceOf[A]))

  /** A scalar function of two arguments */
  def scalar[A, B, R](returnType: String, f: UdfFunction2[A, B, R]): UserScalarFunction =
    rowFunction(2, returnType)(a => f.apply(a(0).asInstanceOf[A], a(1).asInstanceOf[B]))

  /** A scalar function of three arguments */
  def scalar[A, B, C, R](returnType: String, f: UdfFunction3[A, B, C, R]): UserScalarFunction =
    rowFunction(3, returnType)(a =>
      f.apply(a(0).asInstanceOf[A], a(1).asInstanceOf[B], a(2).asInstanceOf[C])
    )

  /** A scalar function of four arguments */
  def scalar[A, B, C, D, R](
      returnType: String,
      f: UdfFunction4[A, B, C, D, R]
  ): UserScalarFunction =
    rowFunction(4, returnType)(a =>
      f.apply(
        a(0).asInstanceOf[A],
        a(1).asInstanceOf[B],
        a(2).asInstanceOf[C],
        a(3).asInstanceOf[D]
      )
    )

  /** A scalar function over the column vectors of a batch */
  def scalarBatch(returnType: String, f: UdfBatchFunction): UserScalarFunction =
    UserFunction.scalar(name, pairs(params), returnType, isDeterministic) { (args, rows) =>
      f.apply(args.toArray, rows)
    }

  private def tableFunction(n: Int, columns: String)(
      f: Array[AnyRef] => java.lang.Iterable[Array[AnyRef]]
  ): UserTableFunction =
    checkArity(n)
    val cols   = UserFunctionBuilder.parse(columns)
    val toJava = params.map(p => UserFunctionBuilder.toJava(p.ptype)).toArray
    UserFunction.tableRows(name, pairs(params), pairs(cols), isDeterministic) { args =>
      val a = new Array[AnyRef](args.size)
      var i = 0
      while i < a.length do
        a(i) = toJava(i)(args(i))
        i += 1
      val rows = f(a)
      if rows == null then
        Nil
      else
        val out = Seq.newBuilder[IndexedSeq[Any]]
        rows.forEach { row =>
          if row == null then
            throw StatusCode.UDF_ERROR.newException(s"Table function ${name} returned a null row")
          out += row.toIndexedSeq
        }
        out.result()
    }

  end tableFunction

  /** A table function of no arguments; `columns` is `"name: type, ..."` */
  def table(
      columns: String,
      f: UdfFunction0[java.lang.Iterable[Array[AnyRef]]]
  ): UserTableFunction = tableFunction(0, columns)(_ => f.apply())

  /** A table function of one argument */
  def table[A](
      columns: String,
      f: UdfFunction1[A, java.lang.Iterable[Array[AnyRef]]]
  ): UserTableFunction = tableFunction(1, columns)(a => f.apply(a(0).asInstanceOf[A]))

  /** A table function of two arguments */
  def table[A, B](
      columns: String,
      f: UdfFunction2[A, B, java.lang.Iterable[Array[AnyRef]]]
  ): UserTableFunction =
    tableFunction(2, columns)(a => f.apply(a(0).asInstanceOf[A], a(1).asInstanceOf[B]))

  /** A table function of three arguments */
  def table[A, B, C](
      columns: String,
      f: UdfFunction3[A, B, C, java.lang.Iterable[Array[AnyRef]]]
  ): UserTableFunction =
    tableFunction(3, columns)(a =>
      f.apply(a(0).asInstanceOf[A], a(1).asInstanceOf[B], a(2).asInstanceOf[C])
    )

  /** A table function of four arguments */
  def table[A, B, C, D](
      columns: String,
      f: UdfFunction4[A, B, C, D, java.lang.Iterable[Array[AnyRef]]]
  ): UserTableFunction =
    tableFunction(4, columns)(a =>
      f.apply(
        a(0).asInstanceOf[A],
        a(1).asInstanceOf[B],
        a(2).asInstanceOf[C],
        a(3).asInstanceOf[D]
      )
    )

  /** A table function over the column vectors of a batch */
  def tableBatch(columns: String, f: UdfTableBatchFunction): UserTableFunction =
    UserFunction.table(
      name,
      pairs(params),
      pairs(UserFunctionBuilder.parse(columns)),
      isDeterministic
    ) { (args, rows) =>
      f.apply(args.toArray, rows)
    }

end UserFunctionBuilder

object UserFunctionBuilder:

  /** Parameters or columns from `"name: type, ..."` */
  def parse(spec: String): Seq[UserFunctionParam] = spec
    .split(",")
    .toSeq
    .map(_.trim)
    .filter(_.nonEmpty)
    .map { item =>
      item.split(":", 2) match
        case Array(n, t) =>
          UserFunctionParam(n.trim, t.trim.toLowerCase)
        case _ =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"'${item}' needs a name and a type, like 'x: long'")
    }

  /** Engine values of type `t` to the Java values row functions take */
  private[udf] def toJava(t: PType): Any => AnyRef =
    t match
      case PType.Date =>
        v =>
          if v == null then
            null
          else
            LocalDate.ofEpochDay(v.asInstanceOf[Int].toLong)
      case PType.Timestamp =>
        v =>
          if v == null then
            null
          else
            UdfTime.timestampToHost(v.asInstanceOf[Long])
      case _ =>
        v => v.asInstanceOf[AnyRef]

end UserFunctionBuilder

/** Timestamps as the platform's host values: java.time.LocalDateTime on the JVM */
trait UdfTimeCompat:
  /** A timestamp's micros as the value row functions take */
  def timestampToHost(micros: Long): AnyRef

  /** The micros of a host timestamp value a row function returned, or None for other values */
  def hostTimestampMicros(v: Any): Option[Long]

private[udf] object UdfTime extends UdfTimeCompatImpl
