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
package wvlet.lang.engine.expr

import wvlet.lang.ext.NativeFunction
import wvlet.lang.api.StatusCode
import wvlet.lang.engine.QueryClock
import wvlet.lang.engine.plan.VExprs
import wvlet.lang.engine.vector.*

import java.math.BigDecimal as JBigDecimal
import java.math.RoundingMode
import scala.collection.immutable.NumericRange

/**
  * Scalar functions by (DuckDB-compatible) name. Every function receives bound argument expressions
  * and returns a bound expression, or None when the name is unknown
  */
object ScalarFunctions:

  private type Builder = Seq[VExpr] => VExpr

  /** A function: the numbers of arguments it takes, all of which `build` reads */
  private case class Function(counts: ArgCount, build: Builder)

  def lookup(name: String, args: Seq[VExpr]): Option[VExpr] = build(name, args).map(
    withRefs(name, args, _)
  )

  /** [[lookup]] without the [[FnRef]]s of its row functions, for calls evaluated per row */
  private[expr] def build(name: String, args: Seq[VExpr]): Option[VExpr] = registry
    .get(name.toLowerCase)
    .map { f =>
      f.counts.check(name, args.size)
      f.build(args)
    }

  /**
    * The function of the `index`-th row function that `lookup(name, args)` creates, as
    * [[FnRef.Scalar]] records it
    */
  def functionAt(name: String, args: Seq[VExpr], index: Int): Array[Any] => Any =
    rowFnAt(name, args, index).f

  /**
    * The positions of the constant arguments of `name(args)` that the `index`-th row function reads
    * into its function: those that its arguments, as built, don't hold
    */
  private[expr] def constantsReadAt(name: String, args: Seq[VExpr], index: Int): Seq[Int] =
    val r                                  = rowFnAt(name, args, index)
    def holds(x: VExpr, c: VExpr): Boolean =
      (
        x eq c
      ) || x.children.exists(holds(_, c))
    args.indices.filter(i => args(i).isInstanceOf[Const] && !r.args.exists(holds(_, args(i))))

  private def rowFnAt(name: String, args: Seq[VExpr], index: Int): RowFn =
    def find(e: VExpr): Option[RowFn] =
      e match
        case r: RowFn if isRefOf(r.ref, name, args, index) =>
          Some(r)
        case _ if args.exists(_ eq e) =>
          None
        case _ =>
          e.children
            .iterator
            .map(find)
            .collectFirst { case Some(r) =>
              r
            }
    lookup(name, args).flatMap(find) match
      case Some(r) =>
        r
      case None =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"No row function ${index} in ${name}(${args.map(_.display).mkString(",")})"
          )

  private def isRefOf(ref: FnRef, name: String, args: Seq[VExpr], index: Int): Boolean =
    ref match
      case FnRef.Scalar(n, a, i) =>
        i == index && (a eq args) && n == name
      case _ =>
        false

  /**
    * `e`, the expression of `lookup(name, args)`, whose new row functions without a reference
    * record the call ([[FnRef.Scalar]]), numbered in pre-order
    */
  private def withRefs(name: String, args: Seq[VExpr], e: VExpr): VExpr =
    def isArg(x: VExpr): Boolean  = args.exists(_ eq x)
    def hasNew(x: VExpr): Boolean =
      !isArg(x) && (x.isInstanceOf[RowFn] || x.children.exists(hasNew))
    if !hasNew(e) then
      e
    else
      var next                  = 0
      def loop(x: VExpr): VExpr =
        if isArg(x) then
          x
        else
          val withRef =
            x match
              case r: RowFn =>
                val index = next
                next += 1
                if r.ref eq FnRef.Unregistered then
                  r.copy(ref = FnRef.Scalar(name, args, index))
                else
                  r
              case other =>
                other
          if withRef.children.exists(hasNew) then
            try
              VExprs.mapChildren(withRef, loop)
            catch
              // A kind of expression that mapChildren can't copy keeps its functions unregistered
              case _: IllegalStateException =>
                withRef
          else
            withRef
      loop(e)

  end withRefs

  def isDefined(name: String): Boolean = registry.contains(name.toLowerCase)

  /** Every name in the scalar registry, lowercase */
  def names: Set[String] = registry.keySet

  /** Whether the argument may be a list: untyped, and not a constant of another kind (a BLOB) */
  private def maybeList(e: VExpr): Boolean =
    e match
      case Const(v, t) =>
        isList(v) || t.isInstanceOf[PType.ListT]
      case _ =>
        e.ptype.isNested

  private def isList(v: Any): Boolean =
    v match
      case _: Seq[?] | _: Array[?] =>
        true
      case _ =>
        false

  private def listOf(v: Any): Seq[Any] =
    v match
      case xs: Seq[?] =>
        xs
      case xs: Array[?] =>
        xs.toSeq
      case other =>
        Seq(other)

  /**
    * A list of the values, typed by their common type as DuckDB's list constructor: `[1, 2.5]` is a
    * list of decimals. Values of mixed kinds, such as structs beside numbers, make an untyped list
    */
  def typedList(name: String, vs: Seq[VExpr]): VExpr =
    val element = valueType(vs.map(_.ptype))
    if element == PType.AnyT then
      RowFns(name, vs, PType.AnyT, nullSafe = true)("to_list")
    else
      val typed = vs.map {
        case v if v.ptype == element =>
          v
        case Const(v, from) =>
          Const(ValueOps.cast(v, from, element), element)
        case v =>
          CastExpr(v, element)
      }
      RowFns(name, typed, PType.ListT(element), nullSafe = true)("to_list")

  /** The type of a list holding the elements of list `e`: its own list type, or Any if unknown */
  private[expr] def sameList(e: VExpr): PType =
    e.ptype match
      case l: PType.ListT =>
        l
      case _ =>
        PType.AnyT

  /**
    * list_concat's arguments cast to one list type, as DuckDB's binder does: numbers widen, and
    * lists of other kinds are an error. Untyped lists keep their values and give an untyped list
    */
  private def concatTyped(args: Seq[VExpr]): (Seq[VExpr], PType) =
    // The common type of two element types; None if they have none. Text widens to nothing
    // else here, unlike a string literal beside a date
    def widen(a: PType, b: PType): Option[PType] =
      (a, b) match
        case _ if a == b || b == PType.Null =>
          Some(a)
        case (PType.Null, _) =>
          Some(b)
        case (PType.ListT(x), PType.ListT(y)) =>
          widen(x, y).map(PType.ListT(_))
        case (PType.MapT(ak, av), PType.MapT(bk, bv)) =>
          for
            k <- widen(ak, bk)
            v <- widen(av, bv)
          yield PType.MapT(k, v)
        // As DuckDB, the fields of both by name, those of one struct only kept as NULL in the other
        case (a: PType.StructT, b: PType.StructT) =>
          val common = a
            .fields
            .map((n, t) => b.field(n).fold(Some(n -> t))((_, u) => widen(t, u).map(n -> _)))
          Option
            .when(common.forall(_.isDefined))(common.flatten)
            .map(fs => PType.StructT(fs ++ b.fields.filter((n, _) => a.field(n).isEmpty)))
        case _ if a == PType.Str || b == PType.Str =>
          None
        case _ =>
          Some(PType.commonValue(a, b)).filter(_ != PType.AnyT)

    def hasUnknown(t: PType): Boolean =
      t match
        case PType.ListT(e) =>
          hasUnknown(e)
        case PType.StructT(fields) =>
          fields.exists((_, f) => hasUnknown(f))
        case PType.MapT(k, v) =>
          hasUnknown(k) || hasUnknown(v)
        case _ =>
          t == PType.AnyT

    // Lists of unknown elements (untyped values, or structs and maps holding them) keep their
    // values as they are
    if args.exists(a => a.ptype != PType.Null && !a.ptype.isInstanceOf[PType.ListT]) ||
      args.exists(a => hasUnknown(a.ptype))
    then
      (args, PType.AnyT)
    else
      val element =
        args
          .map(_.ptype)
          .collect { case PType.ListT(e) =>
            e
          }
          .foldLeft(PType.Null: PType) { (acc, e) =>
            widen(acc, e).getOrElse {
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(
                  s"Cannot concatenate lists of types ${PType.ListT(acc).name} and ${PType
                      .ListT(e)
                      .name}"
                )
            }
          }
      val target = PType.ListT(element)
      val cast   = args.map { a =>
        a.ptype match
          case PType.ListT(e) if e != element && e != PType.Null =>
            CastExpr(a, target)
          case _ =>
            a
      }
      (cast, target)
    end if

  end concatTyped

  /** The list type of a map's keys or values */
  private def mapSide(m: VExpr, key: Boolean): PType =
    m.ptype match
      case PType.MapT(k, v) =>
        PType.ListT(
          if key then
            k
          else
            v
        )
      case _ =>
        PType.AnyT

  /** A map of the keys `ks` to the values `vs`, each side widened to one type when it has one */
  def typedMap(ks: Seq[VExpr], vs: Seq[VExpr]): VExpr =
    def common(xs: Seq[VExpr]): PType               = valueType(xs.map(_.ptype))
    val (kt, vt)                                    = (common(ks), common(vs))
    def widen(xs: Seq[VExpr], t: PType): Seq[VExpr] = xs.map {
      case x if x.ptype == t || t == PType.AnyT =>
        x
      case Const(x, from) =>
        Const(ValueOps.cast(x, from, t), t)
      case x =>
        CastExpr(x, t)
    }
    val t =
      if kt == PType.AnyT || vt == PType.AnyT then
        PType.AnyT
      else
        PType.MapT(kt, vt)
    RowFns("map", widen(ks, kt) ++ widen(vs, vt), t, nullSafe = true)("map", ks.size)

  private def str(e: VExpr): VExpr =
    if e.ptype == PType.Str then
      e
    else
      CastExpr(e, PType.Str)

  /**
    * A string argument of an encoding function. Other types are rejected rather than cast, since
    * e.g. DuckDB's hex of an integer encodes the number, not the bytes of its text
    */
  private def stringArg(name: String, e: VExpr): VExpr =
    e.ptype match
      // AnyT holds e.g. elements of a non-constant list, which are strings here at run time
      case PType.Str | PType.Null | PType.AnyT =>
        str(e)
      case other =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"${name} of ${other} is not supported in the engine; pass a string")

  /** Functions that return a new value on every call, so must not be folded or moved */
  val volatileFunctions: Set[String] = Set("random", "uuid", "uuidv7", "nanoid", "ulid_string")

  /** A random version-4 UUID string */
  private def randomUUID(): String =
    val r     = scala.util.Random
    val bytes = new Array[Byte](16)
    r.nextBytes(bytes)
    bytes(6) =
      (
        (
          bytes(6) & 0x0f
        ) | 0x40
      ).toByte
    bytes(8) =
      (
        (
          bytes(8) & 0x3f
        ) | 0x80
      ).toByte
    val h = Encoding.hex(bytes)
    s"${h.substring(0, 8)}-${h.substring(8, 12)}-${h.substring(12, 16)}-${h.substring(16, 20)}-${h
        .substring(20)}"

  private[expr] def toLong(e: VExpr): VExpr =
    if e.ptype == PType.Int64 then
      e
    else
      CastExpr(e, PType.Int64)

  private def toDouble(e: VExpr): VExpr =
    if e.ptype == PType.Float64 then
      e
    else
      CastExpr(e, PType.Float64)

  private def fn(name: String, args: Seq[VExpr], out: PType)(f: Array[Any] => Any): VExpr = RowFn(
    name,
    args,
    out,
    f
  )

  private def nullSafeFn(name: String, args: Seq[VExpr], out: PType)(f: Array[Any] => Any): VExpr =
    RowFn(name, args, out, f, nullSafe = true)

  private def commonType(args: Seq[VExpr]): PType = valueType(args.map(_.ptype))

  /**
    * The type of a column holding values of the types `ts` ([[PType.commonValue]]). Lists, structs,
    * or maps without a common type fail, as in DuckDB
    */
  def valueType(ts: Seq[PType]): PType =
    ts.foldLeft(PType.Null: PType) { (a, b) =>
      if PType.nestedConflict(a, b) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Cannot combine types ${sqlTypeName(a)} and ${sqlTypeName(
                b
              )} - an explicit cast is required"
          )
      PType.commonValue(a, b)
    }

  /** `begin + len`, saturating at Long.MaxValue for a region running past every string */
  private[expr] def regionEnd(begin: Long, len: Long): Long =
    if begin > 0 && len > Long.MaxValue - begin then
      Long.MaxValue
    else
      begin + len

  /** The characters `left(s, n)` and `right(s, n)` keep: `n` of them, or all but `-n` */
  private def codePointsKept(s: String, n: Long): Int =
    val cps = s.codePointCount(0, s.length).toLong
    (
      if n >= 0 then
        math.min(n, cps)
      else
        math.max(0L, cps + n)
    ).toInt

  private[expr] def utf8Substring(s: String, start: Long, len: Option[Long]): String =
    // SQL substring: 1-origin; start <= 0 counts the positions before the string
    val cps   = s.codePointCount(0, s.length)
    val begin =
      if start > 0 then
        start - 1
      else if start == 0 then
        -1
      else
        cps + start
    val end =
      len match
        case Some(l) =>
          if l < 0 then
            throw StatusCode.INVALID_ARGUMENT.newException(s"Negative substring length: ${l}")
          regionEnd(begin, l)
        case None =>
          cps.toLong
    val b = math.max(0L, begin)
    val e = math.min(cps.toLong, end)
    if b >= e then
      ""
    else
      val bi = s.offsetByCodePoints(0, b.toInt)
      val ei = s.offsetByCodePoints(
        bi,
        (
          e - b
        ).toInt
      )
      s.substring(bi, ei)

  end utf8Substring

  private def datePart(part: String, ptype: PType, v: Any): Long =
    val micros: Long =
      ptype match
        case PType.Date =>
          v.asInstanceOf[Int].toLong * ValueOps.MicrosPerDay
        case PType.Timestamp | PType.TimestampTz =>
          v.asInstanceOf[Long]
        case PType.Str =>
          ValueOps.parseTimestamp(v.asInstanceOf[String])
        case _ =>
          throw StatusCode.INVALID_ARGUMENT.newException(s"Cannot extract ${part} from ${ptype}")
    val day      = Math.floorDiv(micros, ValueOps.MicrosPerDay).toInt
    val rest     = Math.floorMod(micros, ValueOps.MicrosPerDay)
    lazy val ymd = ValueOps.civilFromDays(day)
    part.toLowerCase match
      case "year" | "years" | "y" =>
        ymd._1
      case "month" | "months" | "mon" =>
        ymd._2
      case "day" | "days" | "d" | "dayofmonth" =>
        ymd._3
      case "quarter" =>
        (
          ymd._2 - 1
        ) / 3 + 1
      case "hour" | "hours" | "h" =>
        rest / (3600L * ValueOps.MicrosPerSecond)
      case "minute" | "minutes" | "m" =>
        (
          rest / (60L * ValueOps.MicrosPerSecond)
        ) % 60
      case "second" | "seconds" | "s" =>
        (
          rest / ValueOps.MicrosPerSecond
        ) % 60
      case "millisecond" | "milliseconds" | "ms" =>
        (
          rest / 1000L
        ) % 60000L
      case "microsecond" | "microseconds" | "us" =>
        rest % (60L * ValueOps.MicrosPerSecond)
      case "dow" | "dayofweek" =>
        // Sunday = 0
        Math.floorMod(day + 4, 7).toLong
      case "isodow" =>
        val d = Math.floorMod(day + 3, 7) + 1
        d.toLong
      case "doy" | "dayofyear" =>
        day - ValueOps.daysFromCivil(ymd._1, 1, 1) + 1L
      case "week" | "weeks" | "w" | "weekofyear" =>
        isoWeek(day)
      case other =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Unsupported date part: ${other}")
    end match

  end datePart

  private def isoWeek(day: Int): Long =
    // Thursday of the same ISO week decides the year
    val isoDow    = Math.floorMod(day + 3, 7) + 1
    val thursday  = day - isoDow + 4
    val (y, _, _) = ValueOps.civilFromDays(thursday)
    val jan1      = ValueOps.daysFromCivil(y, 1, 1)
    (
      (
        thursday - jan1
      ) / 7 + 1
    ).toLong

  def dateTrunc(part: String, ptype: PType, v: Any): Any =
    val micros: Long =
      ptype match
        case PType.Date =>
          v.asInstanceOf[Int].toLong * ValueOps.MicrosPerDay
        case _ =>
          v.asInstanceOf[Long]
    val day                       = Math.floorDiv(micros, ValueOps.MicrosPerDay).toInt
    val (y, m, _)                 = ValueOps.civilFromDays(day)
    val truncatedDay: Option[Int] =
      part.toLowerCase match
        case "year" | "years" =>
          Some(ValueOps.daysFromCivil(y, 1, 1))
        case "quarter" =>
          Some(
            ValueOps.daysFromCivil(
              y,
              (
                (
                  m - 1
                ) / 3
              ) * 3 + 1,
              1
            )
          )
        case "month" | "months" =>
          Some(ValueOps.daysFromCivil(y, m, 1))
        case "week" | "weeks" =>
          Some(day - (Math.floorMod(day + 3, 7)))
        case "day" | "days" =>
          Some(day)
        case _ =>
          None
    truncatedDay match
      case Some(d) =>
        if ptype == PType.Date then
          d
        else
          d.toLong * ValueOps.MicrosPerDay
      case None =>
        val unit =
          part.toLowerCase match
            case "hour" | "hours" =>
              3600L * ValueOps.MicrosPerSecond
            case "minute" | "minutes" =>
              60L * ValueOps.MicrosPerSecond
            case "second" | "seconds" =>
              ValueOps.MicrosPerSecond
            case other =>
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(s"Unsupported date_trunc unit: ${other}")
        Math.floorDiv(micros, unit) * unit

  end dateTrunc

  /** Add an interval amount of the given unit to a date or timestamp */
  def addInterval(ptype: PType, v: Any, unit: String, amount: Long): Any =
    unit.toLowerCase.stripSuffix("s") match
      case "year" =>
        addMonthsTo(
          ptype,
          v,
          (
            amount * 12
          ).toInt
        )
      case "quarter" =>
        addMonthsTo(
          ptype,
          v,
          (
            amount * 3
          ).toInt
        )
      case "month" =>
        addMonthsTo(ptype, v, amount.toInt)
      case "week" =>
        addMicros(ptype, v, amount * 7 * ValueOps.MicrosPerDay)
      case "day" =>
        addMicros(ptype, v, amount * ValueOps.MicrosPerDay)
      case "hour" =>
        addMicros(ptype, v, amount * 3600L * ValueOps.MicrosPerSecond)
      case "minute" =>
        addMicros(ptype, v, amount * 60L * ValueOps.MicrosPerSecond)
      case "second" =>
        addMicros(ptype, v, amount * ValueOps.MicrosPerSecond)
      case "millisecond" =>
        addMicros(ptype, v, amount * 1000L)
      case other =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Unsupported interval unit: ${unit}")

  private def addMonthsTo(ptype: PType, v: Any, months: Int): Any =
    ptype match
      case PType.Date =>
        ValueOps.addMonths(v.asInstanceOf[Int], months)
      case _ =>
        ValueOps.addMonthsToTimestamp(v.asInstanceOf[Long], months)

  private def addMicros(ptype: PType, v: Any, micros: Long): Any =
    ptype match
      case PType.Date if micros % ValueOps.MicrosPerDay == 0 =>
        v.asInstanceOf[Int] + (
          micros / ValueOps.MicrosPerDay
        ).toInt
      case PType.Date =>
        v.asInstanceOf[Int].toLong * ValueOps.MicrosPerDay + micros
      case _ =>
        v.asInstanceOf[Long] + micros

  private def dateDiff(unit: String, from: Long, to: Long): Long =
    unit.toLowerCase.stripSuffix("s") match
      case "day" =>
        Math.floorDiv(to, ValueOps.MicrosPerDay) - Math.floorDiv(from, ValueOps.MicrosPerDay)
      case "week" =>
        (
          Math.floorDiv(to, ValueOps.MicrosPerDay) - Math.floorDiv(from, ValueOps.MicrosPerDay)
        ) / 7
      case "hour" =>
        Math.floorDiv(to, 3600L * ValueOps.MicrosPerSecond) -
          Math.floorDiv(from, 3600L * ValueOps.MicrosPerSecond)
      case "minute" =>
        Math.floorDiv(to, 60L * ValueOps.MicrosPerSecond) -
          Math.floorDiv(from, 60L * ValueOps.MicrosPerSecond)
      case "second" =>
        Math.floorDiv(to, ValueOps.MicrosPerSecond) - Math.floorDiv(from, ValueOps.MicrosPerSecond)
      case "month" | "year" | "quarter" =>
        val (y1, m1, _) = ValueOps.civilFromDays(Math.floorDiv(from, ValueOps.MicrosPerDay).toInt)
        val (y2, m2, _) = ValueOps.civilFromDays(Math.floorDiv(to, ValueOps.MicrosPerDay).toInt)
        val months      =
          (
            y2 - y1
          ) * 12L + (m2 - m1)
        unit.toLowerCase.stripSuffix("s") match
          case "month" =>
            months
          case "quarter" =>
            (
              (
                y2 * 12L + m2 - 1
              ) / 3
            ) - (
              (
                y1 * 12L + m1 - 1
              ) / 3
            )
          case _ =>
            (
              y2 - y1
            ).toLong
      case other =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Unsupported date_diff unit: ${unit}")

  private def toMicros(ptype: PType, v: Any): Long =
    ptype match
      case PType.Date =>
        v.asInstanceOf[Int].toLong * ValueOps.MicrosPerDay
      case PType.Timestamp | PType.TimestampTz =>
        v.asInstanceOf[Long]
      case _ =>
        ValueOps.parseTimestamp(ValueOps.toStr(v))

  private def strftime(micros: Long, format: String): String =
    val day         = Math.floorDiv(micros, ValueOps.MicrosPerDay).toInt
    val rest        = Math.floorMod(micros, ValueOps.MicrosPerDay)
    val (y, m, d)   = ValueOps.civilFromDays(day)
    val secs        = rest / ValueOps.MicrosPerSecond
    def p2(x: Long) =
      if x < 10 then
        s"0${x}"
      else
        x.toString
    val sb = StringBuilder()
    var i  = 0
    while i < format.length do
      val c = format.charAt(i)
      if c == '%' && i + 1 < format.length then
        format.charAt(i + 1) match
          case 'Y' =>
            sb.append(y)
          case 'm' =>
            sb.append(p2(m))
          case 'd' =>
            sb.append(p2(d))
          case 'H' =>
            sb.append(p2(secs / 3600))
          case 'M' =>
            sb.append(
              p2(
                (
                  secs % 3600
                ) / 60
              )
            )
          case 'S' =>
            sb.append(p2(secs % 60))
          case 'y' =>
            sb.append(p2(y % 100))
          case 'j' =>
            val doy = day - ValueOps.daysFromCivil(y, 1, 1) + 1
            sb.append(f"${doy}%03d")
          case '%' =>
            sb.append('%')
          case other =>
            sb.append('%').append(other)
        i += 2
      else
        sb.append(c)
        i += 1
      end if
    end while
    sb.toString

  end strftime

  // String.codePoints() returns a java.util.stream.IntStream, which Scala.js doesn't provide
  private def codePointArray(s: String): Array[Int] =
    val out = Array.newBuilder[Int]
    var i   = 0
    while i < s.length do
      val cp = s.codePointAt(i)
      out += cp
      i += Character.charCount(cp)
    out.result()

  /** Levenshtein distance over code points */
  private def levenshtein(x: String, y: String): Int =
    val a    = codePointArray(x)
    val b    = codePointArray(y)
    var prev = Array.tabulate(b.length + 1)(identity)
    var cur  = new Array[Int](b.length + 1)
    var i    = 1
    while i <= a.length do
      cur(0) = i
      var j = 1
      while j <= b.length do
        val cost =
          if a(i - 1) == b(j - 1) then
            0
          else
            1
        cur(j) = math.min(math.min(cur(j - 1) + 1, prev(j) + 1), prev(j - 1) + cost)
        j += 1
      val t = prev
      prev = cur
      cur = t
      i += 1
    prev(b.length)

  /**
    * How many times repeat copies a value of `size` elements or characters: none for n <= 0, and an
    * error past what a list or string holds, as DuckDB's "the result is too large"
    */
  private def repeatCount(size: Int, n: Long, what: String): Int =
    if n <= 0 || size == 0 then
      0
    else if n > Int.MaxValue / size then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Cannot create a ${what} of size: '${size}' * '${n}', " + "the result is too large"
        )
    else
      n.toInt

  private def outOfRange(name: String) = StatusCode
    .INVALID_ARGUMENT
    .newException(s"${name} value is out of range")

  /** |x|, failing for Long.MinValue, whose absolute value is not a long */
  private def absExact(name: String, x: Long): Long =
    if x == Long.MinValue then
      throw outOfRange(name)
    else
      math.abs(x)

  /** Greatest common divisor, non-negative (0 for gcd(0, 0)) */
  private def gcd(x: Long, y: Long): Long =
    var a = absExact("gcd", x)
    var b = absExact("gcd", y)
    while b != 0 do
      val t = a % b
      a = b
      b = t
    a

  /**
    * Round to `digits` decimal places with the given rounding mode, as DuckDB: decimals keep their
    * type, integers round to tens and hundreds with negative digits, and doubles round their exact
    * binary value (2.675 is 2.67499..., so it rounds to 2.67)
    */
  /**
    * asinh without cancellation for negative inputs, precision loss near 0, or overflow when huge
    */
  private def asinh(d: Double): Double =
    val a = math.abs(d)
    val r =
      if a > 1e8 then
        math.log(a) + math.log(2)
      else
        math.log1p(a + a * a / (1 + math.sqrt(1 + a * a)))
    if d < 0 then
      -r
    else
      r

  /** acosh, NaN below 1, computed without squaring the input */
  private def acosh(d: Double): Double =
    if d > 1e8 then
      math.log(d) + math.log(2)
    else
      math.log(d + math.sqrt(d - 1) * math.sqrt(d + 1))

  /**
    * Round a finite double to `digits` decimal places as its exact binary value would round. Away
    * from ties, the scaled value rounds the same way, so only near-ties take the exact BigDecimal
    * path
    */
  private def roundDouble(v: Double, digits: Int, mode: RoundingMode): Double =
    if digits >= 0 && digits <= 15 then
      val p      = math.pow(10, digits)
      val scaled = v * p
      val frac   = math.abs(scaled - math.floor(scaled))
      if math.abs(scaled) < 1e15 && math.abs(frac - 0.5) > 1e-6 then
        return math.rint(scaled) / p
    JBigDecimal(v).setScale(digits, mode).doubleValue()

  private def numericRound(name: String, args: Seq[VExpr], mode: RoundingMode): VExpr =
    val x      = args.head
    val digits =
      args.lift(1) match
        case Some(Const(v, _)) if v != null =>
          ValueOps.toInt(v)
        case Some(other) =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"${name} requires a constant number of digits")
        case None =>
          0
    x.ptype match
      case d: PType.Decimal =>
        val outType = PType.decimal(d.precision, math.max(0, math.min(d.scale, digits)))
        // Rounded to `digits`, then shown at the output scale (exact: no digits are dropped)
        fn(name, Seq(x), outType)(a =>
          a(0).asInstanceOf[JBigDecimal].setScale(digits, mode).setScale(outType.scale)
        )
      case PType.Int32 | PType.Int64 if digits >= 0 =>
        x
      case t @ (PType.Int32 | PType.Int64) =>
        // Negative digits round integers to tens, hundreds, ...: round(25, -1) = 30
        fn(name, Seq(x), t) { a =>
          try
            val r = JBigDecimal
              .valueOf(ValueOps.toLong(a(0)))
              .setScale(digits, mode)
              .longValueExact()
            if t == PType.Int32 then
              Math.toIntExact(r)
            else
              r
          catch
            case _: ArithmeticException =>
              throw outOfRange(name)
        }
      case _ =>
        fn(name, Seq(toDouble(x)), PType.Float64) { a =>
          val v = a(0).asInstanceOf[Double]
          if v.isNaN || v.isInfinite then
            v
          else
            roundDouble(v, digits, mode)
        }
    end match

  end numericRound

  private val registry: Map[String, Function] =
    val m                                                       = Map.newBuilder[String, Function]
    def reg(names: String*)(counts: ArgCount)(b: Builder): Unit = names.foreach(n =>
      m += n -> Function(counts, b)
    )
    import ArgCount.*

    // ---- strings ----
    reg("length", "char_length", "character_length", "len")(exactly(1)) { args =>
      args.head.ptype match
        case PType.AnyT | _: PType.ListT | _: PType.StructT | _: PType.MapT =>
          fn("length", args, PType.Int64) { a =>
            a(0) match
              case s: Seq[?] =>
                s.size.toLong
              case s: String =>
                s.codePointCount(0, s.length).toLong
              case other =>
                other.toString.length.toLong
          }
        case PType.BinaryT =>
          fn("length", args, PType.Int64)(a => a(0).asInstanceOf[Blob].length.toLong)
        case _ =>
          fn("length", Seq(str(args.head)), PType.Int64)(a =>
            a(0).asInstanceOf[String].codePointCount(0, a(0).asInstanceOf[String].length).toLong
          )
    }
    reg("upper", "ucase")(exactly(1)) { args =>
      fn("upper", Seq(str(args.head)), PType.Str)(a => a(0).asInstanceOf[String].toUpperCase)
    }
    reg("lower", "lcase")(exactly(1)) { args =>
      fn("lower", Seq(str(args.head)), PType.Str)(a => a(0).asInstanceOf[String].toLowerCase)
    }
    reg("trim")(exactly(1, 2)) { args =>
      if args.size == 1 then
        fn("trim", Seq(str(args.head)), PType.Str)(a => TrimSpaces.trim(a(0).asInstanceOf[String]))
      else
        fn("trim", Seq(str(args(0)), str(args(1))), PType.Str) { a =>
          OptionalArguments.trim(a(0).asInstanceOf[String], a(1).asInstanceOf[String], true, true)
        }
    }
    def trimFn(name: String, left: Boolean)(one: String => String): Unit =
      reg(name)(exactly(1, 2)) { args =>
        if args.size == 1 then
          fn(name, Seq(str(args.head)), PType.Str)(a => one(a(0).asInstanceOf[String]))
        else
          fn(name, args.map(stringArg(name, _)), PType.Str)(a =>
            OptionalArguments.trim(
              a(0).asInstanceOf[String],
              a(1).asInstanceOf[String],
              left,
              !left
            )
          )
      }
    trimFn("ltrim", left = true)(TrimSpaces.ltrim)
    trimFn("rtrim", left = false)(TrimSpaces.rtrim)
    reg("reverse")(exactly(1)) { args =>
      fn("reverse", Seq(str(args.head)), PType.Str)(a => a(0).asInstanceOf[String].reverse)
    }
    reg("substring", "substr")(exactly(2, 3)) { args =>
      if args(0).ptype == PType.BinaryT then
        BinaryFunctions.substring(args.head, args.tail.map(toLong))
      else
        val in = str(args(0)) +: args.tail.map(toLong)
        fn("substring", in, PType.Str) { a =>
          utf8Substring(
            a(0).asInstanceOf[String],
            a(1).asInstanceOf[Long],
            if a.length > 2 then
              Some(a(2).asInstanceOf[Long])
            else
              None
          )
        }
    }
    reg("left")(exactly(2)) { args =>
      fn("left", Seq(str(args(0)), toLong(args(1))), PType.Str) { a =>
        val s = a(0).asInstanceOf[String]
        s.substring(0, s.offsetByCodePoints(0, codePointsKept(s, a(1).asInstanceOf[Long])))
      }
    }
    reg("right")(exactly(2)) { args =>
      fn("right", Seq(str(args(0)), toLong(args(1))), PType.Str) { a =>
        val s = a(0).asInstanceOf[String]
        s.substring(s.offsetByCodePoints(s.length, -codePointsKept(s, a(1).asInstanceOf[Long])))
      }
    }
    reg("concat")(atLeast(1)) { args =>
      if args.exists(maybeList) then
        // Lists concatenate as lists, as list_concat
        val values = args.map(a =>
          if a.ptype.isNested then
            a
          else
            str(a)
        )
        // Lists of one element type concatenate to a list of it
        val listType =
          args.map(_.ptype).filter(_ != PType.Null).distinct match
            case Seq(l: PType.ListT) =>
              l
            case _ =>
              PType.AnyT
        nullSafeFn("concat", values, listType) { a =>
          val present = a.iterator.filter(_ != null).toSeq
          if present.nonEmpty && present.forall(isList) then
            present.flatMap(listOf)
          else if present.exists(isList) then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException("concat: Cannot concatenate a list and a value of another type")
          else
            present.map(ValueOps.untypedText).mkString
        }
      else
        // DuckDB's concat skips NULL arguments
        nullSafeFn("concat", args.map(str), PType.Str)(a =>
          a.iterator.filter(_ != null).map(_.toString).mkString
        )
    }
    reg("||", "__wv_concat")(atLeast(1)) { args =>
      fn("||", args.map(str), PType.Str)(a => a.mkString)
    }
    reg("concat_ws")(atLeast(1)) { args =>
      // A list argument adds its elements, skipping NULLs, as in DuckDB
      val values =
        str(args.head) +:
          args
            .tail
            .map(a =>
              if a.ptype.isNested then
                a
              else
                str(a)
            )
      nullSafeFn("concat_ws", values, PType.Str) { a =>
        if a(0) == null then
          null
        else
          a.iterator
            .drop(1)
            .flatMap {
              case xs if isList(xs) =>
                listOf(xs).map {
                  case e if isList(e) =>
                    throw StatusCode
                      .INVALID_ARGUMENT
                      .newException("concat_ws() does not support nested lists")
                  case e =>
                    e
                }
              case x =>
                Seq(x)
            }
            .filter(_ != null)
            .map(ValueOps.untypedText)
            .mkString(a(0).toString)
      }
    }
    // A NULL format or argument gives NULL, as in DuckDB. Numbers keep their type for %d and %f
    reg("printf")(atLeast(1)) { args =>
      val values = args
        .tail
        .map { a =>
          if a.ptype.isNumeric then
            a
          else
            str(a)
        }
      val types = args.tail.map(_.ptype)
      // A constant template is checked once here, even when there are no rows
      val constant =
        args.head match
          case Const(f: String, _) =>
            Some(PrintfFormat.parse(f, types))
          case _ =>
            None
      fn("printf", str(args.head) +: values, PType.Str) { a =>
        constant
          .getOrElse(PrintfFormat.parse(a(0).asInstanceOf[String], types))
          .format(i => a(i + 1))
      }
    }
    reg("replace")(exactly(3)) { args =>
      fn("replace", args.map(str), PType.Str)(a =>
        a(0).asInstanceOf[String].replace(a(1).asInstanceOf[String], a(2).asInstanceOf[String])
      )
    }
    reg("lpad")(exactly(3)) { args =>
      fn("lpad", Seq(str(args(0)), toLong(args(1)), str(args(2))), PType.Str) { a =>
        TextFunctions.pad(
          "lpad",
          a(0).asInstanceOf[String],
          a(1).asInstanceOf[Long],
          a(2).asInstanceOf[String],
          left = true
        )
      }
    }
    reg("rpad")(exactly(3)) { args =>
      fn("rpad", Seq(str(args(0)), toLong(args(1)), str(args(2))), PType.Str) { a =>
        TextFunctions.pad(
          "rpad",
          a(0).asInstanceOf[String],
          a(1).asInstanceOf[Long],
          a(2).asInstanceOf[String],
          left = false
        )
      }
    }
    reg("strpos", "instr", "position")(exactly(2)) { args =>
      fn("strpos", args.map(str), PType.Int64) { a =>
        val s = a(0).asInstanceOf[String]
        val i = s.indexOf(a(1).asInstanceOf[String])
        if i < 0 then
          0L
        else
          s.codePointCount(0, i) + 1L
      }
    }
    reg("starts_with", "prefix")(exactly(2)) { args =>
      fn("starts_with", args.map(str), PType.Bool)(a =>
        a(0).asInstanceOf[String].startsWith(a(1).asInstanceOf[String])
      )
    }
    reg("ends_with", "suffix")(exactly(2)) { args =>
      fn("ends_with", args.map(str), PType.Bool)(a =>
        a(0).asInstanceOf[String].endsWith(a(1).asInstanceOf[String])
      )
    }
    reg("contains")(exactly(2)) { args =>
      if args.head.ptype.isNested then
        // contains(list, x)
        nullSafeFn("contains", args, PType.Bool) { a =>
          a(0) match
            case null =>
              null
            // A NULL needle is NULL, except in an empty list, as in list_contains
            case s: Seq[?] if a(1) == null =>
              if s.isEmpty then
                false
              else
                null
            case s: Seq[?] =>
              s.exists(x => x != null && ValueOps.compare(x, a(1)) == 0)
            case _ if a(1) == null =>
              null
            case other =>
              ValueOps.toStr(other).contains(ValueOps.toStr(a(1)))
        }
      else
        fn("contains", args.map(str), PType.Bool)(a =>
          a(0).asInstanceOf[String].contains(a(1).asInstanceOf[String])
        )
    }
    reg("repeat")(exactly(2)) { args =>
      if maybeList(args(0)) then
        // A list repeats its elements: repeat([1, 2], 2) is [1, 2, 1, 2]
        fn("repeat", Seq(args(0), toLong(args(1))), args(0).ptype) { a =>
          val n = a(1).asInstanceOf[Long]
          if isList(a(0)) then
            val xs = listOf(a(0))
            Seq.fill(repeatCount(xs.size, n, "list"))(xs).flatten
          else
            val s = ValueOps.untypedText(a(0))
            s * repeatCount(s.length, n, "string")
        }
      else
        fn("repeat", Seq(str(args(0)), toLong(args(1))), PType.Str) { a =>
          val s = a(0).asInstanceOf[String]
          s * repeatCount(s.length, a(1).asInstanceOf[Long], "string")
        }
    }
    // As DuckDB, a NULL separator leaves the string whole
    reg("split", "string_split", "str_split")(exactly(2)) { args =>
      nullSafeFn("split", args.map(str), PType.ListT(PType.Str)) { a =>
        if a(0) == null then
          null
        else if a(1) == null then
          IndexedSeq(a(0))
        else
          TextFunctions.split(a(0).asInstanceOf[String], a(1).asInstanceOf[String])
      }
    }
    // A negative index counts from the end, as in DuckDB
    reg("split_part")(exactly(3)) { args =>
      fn("split_part", Seq(str(args(0)), str(args(1)), toLong(args(2))), PType.Str) { a =>
        val parts = TextFunctions.split(a(0).asInstanceOf[String], a(1).asInstanceOf[String])
        val i     = a(2).asInstanceOf[Long]
        val k     =
          if i < 0 then
            parts.length + i
          else
            i - 1
        if i != 0 && k >= 0 && k < parts.length then
          parts(k.toInt)
        else
          ""
      }
    }
    // The options are part of the signature in their parsed form, as they may be a constant
    // expression, which `lookup` doesn't add
    def regexFn(
        name: String,
        args: Seq[VExpr],
        options: Option[VExpr],
        out: PType,
        nullGroup: Boolean = false
    )(f: (Array[Any], java.util.regex.Pattern, RegexOptions) => Any): VExpr =
      val o                        = RegexOptions.of(name, options)
      def call(a: Array[Any]): Any = f(a, o.pattern(a(1).asInstanceOf[String]), o)
      if options.isEmpty then
        fn(name, args, out)(call)
      else
        fn(name, args, out)(KeyedFn(o.key, nullGroup)(call))
    def regexpMatches(name: String, args: Seq[VExpr]): VExpr =
      regexFn(name, args.take(2).map(str), args.lift(2), PType.Bool)((a, p, _) =>
        p.matcher(a(0).asInstanceOf[String]).find()
      )
    reg("regexp_matches")(exactly(2, 3))(regexpMatches("regexp_matches", _))
    // Not a DuckDB function: the options of other engines' regexp_like have other meanings
    reg("regexp_like")(exactly(2))(regexpMatches("regexp_matches", _))
    reg("regexp_replace")(exactly(3, 4)) { args =>
      regexFn("regexp_replace", args.take(3).map(str), args.lift(3), PType.Str) { (a, p, o) =>
        RegexSyntax.replace(
          a(0).asInstanceOf[String],
          p,
          a(2).asInstanceOf[String],
          global = o.global
        )
      }
    }

    /** The text, the pattern, and the group of an extracting function */
    def extractArgs(name: String, args: Seq[VExpr]): Seq[VExpr] =
      args.take(2).map(str) ++
        args
          .lift(2)
          .map { g =>
            g.ptype match
              case PType.Int32 | PType.Int64 | PType.Null =>
                toLong(g)
              case other =>
                throw StatusCode
                  .NOT_IMPLEMENTED
                  .newException(
                    s"${name} with a ${other.name} as its group is not supported in the engine; " +
                      "pass a group number, or constant string options after it"
                  )
          }
    reg("regexp_extract")(exactly(2, 3, 4)) { args =>
      // The third of three arguments is a group, or options
      val (in, options) =
        if args.size == 3 && args(2).ptype == PType.Str then
          (args.take(2), args.lift(2))
        else
          (args.take(3), args.lift(3))
      // As DuckDB, a NULL group of a match is an empty string
      val nullGroup = in
        .lift(2)
        .exists {
          case Const(null, _) =>
            true
          case _ =>
            false
        }
      regexFn(
        "regexp_extract",
        extractArgs(
          "regexp_extract",
          if nullGroup then
            in.take(2)
          else
            in
        ),
        options,
        PType.Str,
        nullGroup
      ) { (a, p, _) =>
        val m     = p.matcher(a(0).asInstanceOf[String])
        val group =
          if a.length > 2 then
            a(2).asInstanceOf[Long].toInt
          else
            0
        if !nullGroup && m.find() then
          Option(m.group(group)).getOrElse("")
        else
          ""
      }
    }
    reg("md5")(exactly(1)) { args =>
      if args.head.ptype == PType.BinaryT then
        fn("md5", args, PType.Str)(a => MD5.hex(a(0).asInstanceOf[Blob].toArray))
      else
        fn("md5", Seq(str(args.head)), PType.Str)(a => MD5.hex(a(0).asInstanceOf[String]))
    }
    // DuckDB's strlen counts UTF-8 bytes, unlike length
    reg("strlen")(exactly(1)) { args =>
      fn("strlen", Seq(stringArg("strlen", args.head)), PType.Int64)(a =>
        TextFunctions.octetLength(a(0).asInstanceOf[String])
      )
    }
    reg("translate")(exactly(3)) { args =>
      (args(1), args(2)) match
        case (Const(f: String, _), Const(t: String, _)) =>
          // Constant character sets: build the mapping once, not per row
          val m = TextFunctions.translation(f, t)
          fn("translate", Seq(str(args(0))), PType.Str)(a =>
            TextFunctions.translate(a(0).asInstanceOf[String], m)
          )
        case _ =>
          fn("translate", args.map(str), PType.Str)(a =>
            TextFunctions.translate(
              a(0).asInstanceOf[String],
              TextFunctions.translation(a(1).asInstanceOf[String], a(2).asInstanceOf[String])
            )
          )
    }
    reg("nfc_normalize")(exactly(1)) { args =>
      fn("nfc_normalize", Seq(stringArg("nfc_normalize", args.head)), PType.Str)(a =>
        TextFunctions.nfcNormalize(a(0).asInstanceOf[String])
      )
    }
    reg("url_encode")(exactly(1)) { args =>
      fn("url_encode", Seq(stringArg("url_encode", args.head)), PType.Str)(a =>
        TextFunctions.urlEncode(a(0).asInstanceOf[String])
      )
    }
    reg("url_decode")(exactly(1)) { args =>
      fn("url_decode", Seq(stringArg("url_decode", args.head)), PType.Str)(a =>
        TextFunctions.urlDecode(a(0).asInstanceOf[String])
      )
    }
    reg("hamming")(exactly(2)) { args =>
      fn("hamming", args.map(str), PType.Int64)(a =>
        TextFunctions.hamming(a(0).asInstanceOf[String], a(1).asInstanceOf[String])
      )
    }
    reg("jaro_winkler_similarity")(exactly(2)) { args =>
      fn("jaro_winkler_similarity", args.map(str), PType.Float64)(a =>
        TextFunctions.jaroWinkler(a(0).asInstanceOf[String], a(1).asInstanceOf[String])
      )
    }
    reg("regexp_extract_all")(exactly(2, 3, 4)) { args =>
      val in = extractArgs("regexp_extract_all", args.take(3))
      regexFn("regexp_extract_all", in, args.lift(3), PType.ListT(PType.Str)) { (a, p, _) =>
        val group =
          if a.length > 2 then
            a(2).asInstanceOf[Long].toInt
          else
            0
        TextFunctions.regexpExtractAll(a(0).asInstanceOf[String], p, group)
      }
    }
    reg("regexp_split_to_array")(exactly(2, 3)) { args =>
      regexFn(
        "regexp_split_to_array",
        args.take(2).map(str),
        args.lift(2),
        PType.ListT(PType.Str)
      ) { (a, p, _) =>
        val s = a(0).asInstanceOf[String]
        // The empty pattern splits into characters, of which there are none
        if s.isEmpty && a(1).asInstanceOf[String].isEmpty then
          Nil
        else
          TextFunctions.regexpSplit(s, p)
      }
    }
    // DuckDB's digests and encoders take text or a BLOB: text is read as its UTF-8 bytes
    reg("sha1")(exactly(1)) { args =>
      if args.head.ptype == PType.BinaryT then
        fn("sha1", args, PType.Str)(a => Encoding.sha1(a(0).asInstanceOf[Blob].toArray))
      else
        fn("sha1", Seq(stringArg("sha1", args.head)), PType.Str)(a =>
          Encoding.sha1(a(0).asInstanceOf[String])
        )
    }
    reg("sha256")(exactly(1)) { args =>
      if args.head.ptype == PType.BinaryT then
        fn("sha256", args, PType.Str)(a => Encoding.sha256(a(0).asInstanceOf[Blob].toArray))
      else
        fn("sha256", Seq(stringArg("sha256", args.head)), PType.Str)(a =>
          Encoding.sha256(a(0).asInstanceOf[String])
        )
    }
    // DuckDB's encode (VARCHAR -> BLOB) and decode (BLOB -> VARCHAR, failing on invalid UTF-8).
    // decode passes text through
    reg("encode")(exactly(1)) { args =>
      BinaryFunctions.utf8Bytes("encode", stringArg("encode", args.head))
    }
    reg("decode")(exactly(1)) { args =>
      if args.head.ptype == PType.BinaryT then
        fn("decode", args, PType.Str)(a => Encoding.utf8(a(0).asInstanceOf[Blob].toArray))
      else
        stringArg("decode", args.head)
    }
    reg("to_base64", "base64")(exactly(1)) { args =>
      if args.head.ptype == PType.BinaryT then
        fn("to_base64", args, PType.Str)(a =>
          java.util.Base64.getEncoder.encodeToString(a(0).asInstanceOf[Blob].toArray)
        )
      else
        fn("to_base64", Seq(stringArg("to_base64", args.head)), PType.Str)(a =>
          Encoding.toBase64(a(0).asInstanceOf[String])
        )
    }
    reg("from_base64")(exactly(1)) { args =>
      fn("from_base64", Seq(stringArg("from_base64", args.head)), PType.BinaryT)(a =>
        Blob.wrap(Encoding.fromBase64(a(0).asInstanceOf[String]))
      )
    }
    reg("hex", "to_hex")(exactly(1)) { args =>
      // Uppercase, as DuckDB's hex of a string's bytes
      if args.head.ptype == PType.BinaryT then
        fn("hex", args, PType.Str)(a => Blob.hex(a(0).asInstanceOf[Blob], upper = true))
      else
        fn("hex", Seq(stringArg("hex", args.head)), PType.Str)(a =>
          Encoding.hex(a(0).asInstanceOf[String].getBytes("UTF-8")).toUpperCase
        )
    }
    reg("unhex", "from_hex")(exactly(1)) { args =>
      fn("unhex", Seq(stringArg("unhex", args.head)), PType.BinaryT)(a =>
        Blob.wrap(Encoding.unhex(a(0).asInstanceOf[String]))
      )
    }
    reg("octet_length")(exactly(1)) { args =>
      if args.head.ptype == PType.BinaryT then
        fn("octet_length", args, PType.Int64)(a => a(0).asInstanceOf[Blob].length.toLong)
      else
        fn("octet_length", Seq(stringArg("octet_length", args.head)), PType.Int64)(a =>
          TextFunctions.octetLength(a(0).asInstanceOf[String])
        )
    }
    reg("xor", "bitwise_xor")(exactly(2)) { args =>
      fn("xor", args.map(toLong), PType.Int64)(a =>
        a(0).asInstanceOf[Long] ^ a(1).asInstanceOf[Long]
      )
    }
    // Trino's varbinary functions, which DuckDB doesn't have
    reg("to_utf8")(exactly(1)) { args =>
      BinaryFunctions.utf8Bytes("to_utf8", stringArg("to_utf8", args.head))
    }
    reg("from_utf8")(exactly(1)) { args =>
      fn("from_utf8", Seq(BinaryFunctions.binaryArg("from_utf8", args.head)), PType.Str)(a =>
        BinaryFunctions.fromUtf8(a(0).asInstanceOf[Blob])
      )
    }
    reg("to_base64url")(exactly(1)) { args =>
      fn("to_base64url", Seq(BinaryFunctions.binaryArg("to_base64url", args.head)), PType.Str)(a =>
        java.util.Base64.getUrlEncoder.encodeToString(a(0).asInstanceOf[Blob].toArray)
      )
    }
    reg("from_big_endian_64")(exactly(1)) { args =>
      fn(
        "from_big_endian_64",
        Seq(BinaryFunctions.binaryArg("from_big_endian_64", args.head)),
        PType.Int64
      )(a => Blob.toLongBigEndian(a(0).asInstanceOf[Blob]))
    }
    reg("to_big_endian_64")(exactly(1)) { args =>
      fn("to_big_endian_64", Seq(toLong(args.head)), PType.BinaryT)(a =>
        Blob.bigEndian64(a(0).asInstanceOf[Long])
      )
    }
    reg("uuid")(exactly(0)) { args =>
      RowFn("uuid", Nil, PType.Str, _ => randomUUID(), nullSafe = true)
    }
    reg("uuidv7")(exactly(0)) { args =>
      RowFn("uuidv7", Nil, PType.Str, _ => IdFunctions.uuidv7(), nullSafe = true)
    }
    reg("nanoid")(exactly(0, 1, 2)) { args =>
      IdFunctions.bindNanoid(args.take(1) ++ args.drop(1).map(stringArg("nanoid", _)))
    }
    reg("to_uuid")(exactly(1)) { args =>
      fn("to_uuid", Seq(stringArg("to_uuid", args.head)), PType.Str)(a =>
        IdFunctions.toUUID(a(0).asInstanceOf[String]).toString
      )
    }
    reg("to_base62")(exactly(1)) { args =>
      fn("to_base62", Seq(stringArg("to_base62", args.head)), PType.Str)(a =>
        IdFunctions.uuidToBase62(a(0).asInstanceOf[String])
      )
    }
    reg("from_base62")(exactly(1)) { args =>
      fn("from_base62", Seq(stringArg("from_base62", args.head)), PType.Str)(a =>
        IdFunctions.uuidFromBase62(a(0).asInstanceOf[String])
      )
    }
    reg("ascii")(exactly(1)) { args =>
      fn("ascii", Seq(str(args.head)), PType.Int64)(a =>
        if a(0).asInstanceOf[String].isEmpty then
          0L
        else
          a(0).asInstanceOf[String].codePointAt(0).toLong
      )
    }
    reg("chr")(exactly(1)) { args =>
      fn("chr", Seq(toLong(args.head)), PType.Str)(a =>
        String(Character.toChars(a(0).asInstanceOf[Long].toInt))
      )
    }

    // ---- numbers ----
    reg("abs")(exactly(1)) { args =>
      val x = args.head
      fn("abs", args, x.ptype) { a =>
        a(0) match
          case i: Int =>
            math.abs(i)
          case l: Long =>
            math.abs(l)
          case d: Double =>
            math.abs(d)
          case b: JBigDecimal =>
            b.abs()
          case other =>
            other
      }
    }
    reg("round")(exactly(1, 2)) { args =>
      numericRound("round", args, RoundingMode.HALF_UP)
    }
    // Banker's rounding (ties to the even neighbor), as DuckDB's round_even
    reg("round_even")(exactly(1, 2)) { args =>
      numericRound("round_even", args, RoundingMode.HALF_EVEN)
    }
    reg("floor")(exactly(1)) { args =>
      args.head.ptype match
        case d: PType.Decimal =>
          fn("floor", args, PType.decimal(d.precision, 0))(a =>
            a(0).asInstanceOf[JBigDecimal].setScale(0, RoundingMode.FLOOR)
          )
        case PType.Int32 | PType.Int64 =>
          args.head
        case _ =>
          fn("floor", Seq(toDouble(args.head)), PType.Float64)(a =>
            math.floor(a(0).asInstanceOf[Double])
          )
    }
    reg("ceil", "ceiling")(exactly(1)) { args =>
      args.head.ptype match
        case d: PType.Decimal =>
          fn("ceil", args, PType.decimal(d.precision, 0))(a =>
            a(0).asInstanceOf[JBigDecimal].setScale(0, RoundingMode.CEILING)
          )
        case PType.Int32 | PType.Int64 =>
          args.head
        case _ =>
          fn("ceil", Seq(toDouble(args.head)), PType.Float64)(a =>
            math.ceil(a(0).asInstanceOf[Double])
          )
    }
    reg("trunc")(exactly(1, 2)) { args =>
      args.head.ptype match
        case _ if args.size == 2 =>
          OptionalArguments.trunc(args(0), args(1))
        case d: PType.Decimal =>
          fn("trunc", args.take(1), PType.decimal(d.precision, 0))(a =>
            a(0).asInstanceOf[JBigDecimal].setScale(0, RoundingMode.DOWN)
          )
        case PType.Int32 | PType.Int64 =>
          args.head
        case _ =>
          fn("trunc", Seq(toDouble(args.head)), PType.Float64)(a =>
            OptionalArguments.towardZero(a(0).asInstanceOf[Double])
          )
    }
    def dbl(name: String)(f: Double => Double): Unit =
      reg(name)(exactly(1)) { args =>
        fn(name, Seq(toDouble(args.head)), PType.Float64)(a => f(a(0).asInstanceOf[Double]))
      }
    dbl("sqrt")(math.sqrt)
    dbl("cbrt")(math.cbrt)
    dbl("exp")(math.exp)
    dbl("ln")(math.log)
    dbl("log10")(math.log10)
    dbl("log2")(d => math.log(d) / math.log(2))
    dbl("sin")(math.sin)
    dbl("cos")(math.cos)
    dbl("tan")(math.tan)
    dbl("asin")(math.asin)
    dbl("acos")(math.acos)
    dbl("atan")(math.atan)
    dbl("degrees")(math.toDegrees)
    dbl("sinh")(math.sinh)
    dbl("cosh")(math.cosh)
    dbl("tanh")(math.tanh)
    dbl("asinh")(asinh)
    dbl("acosh")(acosh)
    dbl("atanh")(d => 0.5 * math.log1p(2 * d / (1 - d)))
    dbl("cot")(d => 1 / math.tan(d))
    reg("gcd")(exactly(2)) { args =>
      fn("gcd", args.map(toLong), PType.Int64)(a =>
        gcd(a(0).asInstanceOf[Long], a(1).asInstanceOf[Long])
      )
    }
    reg("lcm")(exactly(2)) { args =>
      fn("lcm", args.map(toLong), PType.Int64) { a =>
        val x = a(0).asInstanceOf[Long]
        val y = a(1).asInstanceOf[Long]
        if x == 0 || y == 0 then
          0L
        else
          try
            absExact("lcm", Math.multiplyExact(x / gcd(x, y), y))
          catch
            case _: ArithmeticException =>
              throw outOfRange("lcm")
      }
    }
    reg("factorial")(exactly(1)) { args =>
      fn("factorial", Seq(toLong(args.head)), PType.Int64) { a =>
        val n = a(0).asInstanceOf[Long]
        if n < 0 then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("factorial of a negative number is undefined")
        else if n > 20 then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"factorial(${n}) is out of range for a long")
        else
          (
            2L to n
          ).product
      }
    }
    dbl("radians")(math.toRadians)
    reg("log")(exactly(1, 2)) { args =>
      if args.size == 1 then
        fn("log", Seq(toDouble(args.head)), PType.Float64)(a =>
          math.log10(a(0).asInstanceOf[Double])
        )
      else
        fn("log", args.map(toDouble), PType.Float64)(a =>
          math.log(a(1).asInstanceOf[Double]) / math.log(a(0).asInstanceOf[Double])
        )
    }
    reg("power", "pow")(exactly(2)) { args =>
      fn("power", args.map(toDouble), PType.Float64)(a =>
        math.pow(a(0).asInstanceOf[Double], a(1).asInstanceOf[Double])
      )
    }
    reg("atan2")(exactly(2)) { args =>
      fn("atan2", args.map(toDouble), PType.Float64)(a =>
        math.atan2(a(0).asInstanceOf[Double], a(1).asInstanceOf[Double])
      )
    }
    reg("pi")(exactly(0)) { _ =>
      Const(math.Pi, PType.Float64)
    }
    reg("sign")(exactly(1)) { args =>
      fn("sign", Seq(toDouble(args.head)), PType.Int64)(a =>
        math.signum(a(0).asInstanceOf[Double]).toLong
      )
    }
    reg("mod")(exactly(2)) { args =>
      // As `%`: the operands aren't cast, so the scale must not shrink as in commonValue
      val t = args.map(_.ptype).reduce(PType.common)
      Arith(
        ArithOp.Mod,
        args(0),
        args(1),
        if t.isIntegral then
          PType.Int64
        else
          t
      )
    }
    reg("ulid_string")(exactly(0)) { _ =>
      RowFn("ulid_string", Nil, PType.Str, _ => NativeFunction.ulid_string, nullSafe = true)
    }
    reg("random")(exactly(0)) { _ =>
      RowFn("random", Nil, PType.Float64, _ => scala.util.Random.nextDouble(), nullSafe = true)
    }
    // The arguments' common type; known types without one fail, as DuckDB's binder does
    def comparableType(args: Seq[VExpr]): PType =
      val t = commonType(args)
      if t == PType.AnyT then
        args.map(_.ptype).filter(p => p != PType.AnyT && p != PType.Null).distinct match
          case Seq(a, b, _*) if args.forall(_.ptype != PType.AnyT) =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Cannot combine types of ${sqlTypeName(a)} and ${sqlTypeName(b)}")
          case _ =>
      t

    reg("greatest")(atLeast(1)) { args =>
      val t = comparableType(args)
      nullSafeFn(
        "greatest",
        args.map(a =>
          if a.ptype == t then
            a
          else
            CastExpr(a, t)
        ),
        t
      ) { a =>
        a.iterator
          .filter(_ != null)
          .reduceOption((x, y) =>
            if ValueOps.compare(x, y) >= 0 then
              x
            else
              y
          )
          .orNull
      }
    }
    reg("least")(atLeast(1)) { args =>
      val t = comparableType(args)
      nullSafeFn(
        "least",
        args.map(a =>
          if a.ptype == t then
            a
          else
            CastExpr(a, t)
        ),
        t
      ) { a =>
        a.iterator
          .filter(_ != null)
          .reduceOption((x, y) =>
            if ValueOps.compare(x, y) <= 0 then
              x
            else
              y
          )
          .orNull
      }
    }

    // ---- conditionals ----
    reg("coalesce")(atLeast(1)) { args =>
      Coalesce(args, commonType(args))
    }
    reg("ifnull")(exactly(2)) { args =>
      Coalesce(args, commonType(args))
    }
    reg("nullif")(exactly(2)) { args =>
      val t = PType.common(args(0).ptype, args(1).ptype)
      nullSafeFn("nullif", Seq(CastExpr(args(0), t), CastExpr(args(1), t)), args(0).ptype) { a =>
        if a(0) != null && a(1) != null && ValueOps.compare(a(0), a(1)) == 0 then
          null
        else
          a(0)
      }
    }
    reg("if", "iff")(exactly(3)) { args =>
      val t = valueType(Seq(args(1).ptype, args(2).ptype))
      CaseWhen(Seq(args(0) -> args(1)), Some(args(2)), t)
    }
    reg("typeof")(exactly(1)) { args =>
      Const(sqlTypeName(args.head.ptype), PType.Str)
    }

    // ---- dates ----
    // Seconds since the epoch with the fraction, a DOUBLE as in DuckDB
    def epochSeconds(args: Seq[VExpr]): VExpr =
      val t = args.head.ptype
      if t == PType.IntervalT then
        fn("epoch", args, PType.Float64)(a => Interval.epochSeconds(a(0).asInstanceOf[Interval]))
      else if t == PType.TimeT then
        fn("epoch", args, PType.Float64)(a =>
          ValueOps.toLong(a(0)).toDouble / ValueOps.MicrosPerSecond
        )
      else
        fn("epoch", args, PType.Float64)(a => toMicros(t, a(0)).toDouble / ValueOps.MicrosPerSecond)
    reg("date_part", "datepart")(exactly(2)) { args =>
      val part =
        args.head match
          case Const(v, _) =>
            v.toString
          case _ =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException("date_part requires a constant part name")
      val t = args(1).ptype
      part.toLowerCase match
        case "epoch" =>
          epochSeconds(Seq(args(1)))
        case _ if t == PType.TimeT =>
          fn("date_part", Seq(args(1)), PType.Int64)(a =>
            DateTimeFunctions.timePart(part, ValueOps.toLong(a(0)))
          )
        case "year" | "years" | "y" =>
          fn("date_part", Seq(args(1)), PType.Int64)(
            DateBucket("year")(a => datePart(part, t, a(0)))
          )
        case _ =>
          fn("date_part", Seq(args(1)), PType.Int64)(a => datePart(part, t, a(0)))
    }
    def part(name: String): Unit =
      reg(name)(exactly(1)) { args =>
        val t = args.head.ptype
        if t == PType.TimeT then
          fn(name, args, PType.Int64)(a => DateTimeFunctions.timePart(name, ValueOps.toLong(a(0))))
        else if name == "year" then
          fn(name, args, PType.Int64)(DateBucket("year")(a => datePart(name, t, a(0))))
        else
          fn(name, args, PType.Int64)(a => datePart(name, t, a(0)))
      }
    Seq(
      "year",
      "month",
      "day",
      "hour",
      "minute",
      "second",
      "quarter",
      "dayofweek",
      "dayofyear",
      "week",
      "dayofmonth",
      "isodow",
      "weekofyear"
    ).foreach(part)
    reg("epoch")(exactly(1))(epochSeconds)
    def toInterval(name: String, argType: PType)(f: Any => Interval): Unit =
      reg(name)(exactly(1)) { args =>
        val x = args.head
        if !(
            x.ptype.isNumeric || x.ptype == PType.Null
          ) ||
          (
            argType != PType.Float64 && !(
              x.ptype.isIntegral || x.ptype == PType.Null
            )
          )
        then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"${name} of ${x.ptype} is not supported; pass ${
                  if argType == PType.Float64 then
                    "a number"
                  else
                    "an integer"
                }"
            )
        val arg =
          if x.ptype == argType then
            x
          else
            CastExpr(x, argType)
        fn(name, Seq(arg), PType.IntervalT)(a => f(a(0)))
      }
    toInterval("to_seconds", PType.Float64)(v =>
      Interval.ofFraction(v.asInstanceOf[Double], Interval.MicrosPerSec, "seconds")
    )
    toInterval("to_milliseconds", PType.Float64)(v =>
      Interval.ofFraction(v.asInstanceOf[Double], Interval.MicrosPerMilli, "milliseconds")
    )
    toInterval("to_microseconds", PType.Int64)(v => Interval.ofMicros(v.asInstanceOf[Long]))
    toInterval("to_minutes", PType.Int64)(v =>
      Interval.ofUnits(v.asInstanceOf[Long], Interval.MicrosPerMin)
    )
    toInterval("to_hours", PType.Int64)(v =>
      Interval.ofUnits(v.asInstanceOf[Long], Interval.MicrosPerHour)
    )
    toInterval("to_days", PType.Int64)(v => Interval.ofDays(v.asInstanceOf[Long], 1))
    toInterval("to_weeks", PType.Int64)(v =>
      Interval.ofDays(v.asInstanceOf[Long], Interval.DaysPerWeek)
    )
    toInterval("to_months", PType.Int64)(v => Interval.ofMonths(v.asInstanceOf[Long], 1))
    toInterval("to_quarters", PType.Int64)(v => Interval.ofMonths(v.asInstanceOf[Long], 3))
    toInterval("to_years", PType.Int64)(v => Interval.ofMonths(v.asInstanceOf[Long], 12))
    toInterval("to_decades", PType.Int64)(v => Interval.ofMonths(v.asInstanceOf[Long], 120))
    toInterval("to_centuries", PType.Int64)(v => Interval.ofMonths(v.asInstanceOf[Long], 1200))
    toInterval("to_millennia", PType.Int64)(v => Interval.ofMonths(v.asInstanceOf[Long], 12000))
    reg("dayname")(exactly(1)) { args =>
      val t = args.head.ptype
      fn("dayname", args, PType.Str)(a => DateTimeFunctions.dayName(toMicros(t, a(0))))
    }
    reg("monthname")(exactly(1)) { args =>
      val t = args.head.ptype
      fn("monthname", args, PType.Str)(a => DateTimeFunctions.monthName(toMicros(t, a(0))))
    }
    reg("isoyear")(exactly(1)) { args =>
      val t = args.head.ptype
      fn("isoyear", args, PType.Int64)(a => DateTimeFunctions.isoYear(toMicros(t, a(0))))
    }
    def strptimeFn(name: String, failAsNull: Boolean): Unit =
      def emptyFormat = StatusCode
        .INVALID_ARGUMENT
        .newException("Failed to parse format specifier \"\": empty format string")
      def emptyList = StatusCode
        .INVALID_ARGUMENT
        .newException(s"${name} format list must not be empty")
      // One format, or a list of formats tried in order (DuckDB): the first that parses wins
      def formatsOf(v: Any): Seq[String] =
        def element(x: Any): String =
          x match
            case f: String =>
              f
            case other =>
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(s"${name} formats must be non-NULL strings, but got ${other}")
        val fs =
          v match
            case f: String =>
              Seq(f)
            case xs: Seq[?] =>
              xs.map(element)
            case xs: Array[?] =>
              xs.toSeq.map(element)
            case other =>
              Seq(other.toString)
        if fs.isEmpty then
          throw emptyList
        if fs.exists(_.isEmpty) then
          throw emptyFormat
        fs
      reg(name)(exactly(2)) { args =>
        val listed = maybeList(args(1))
        // The result type depends on the format: a format with a zone gives an instant
        val constant: Option[Seq[String]] =
          args(1) match
            case Const(null, _) =>
              None
            case Const(v, _) =>
              Some(formatsOf(v))
            case _ =>
              None
        val out =
          constant match
            case Some(fs) =>
              val zones = fs.map(DateTimeFunctions.hasZone).distinct
              if zones.size > 1 then
                throw StatusCode
                  .NOT_IMPLEMENTED
                  .newException(
                    s"${name} with formats both with and without a time zone is not supported by the wvlet engine yet"
                  )
              if zones.head then
                PType.TimestampTz
              else
                PType.Timestamp
            case None =>
              PType.Timestamp
        val formatArg =
          if listed then
            args(1)
          else
            str(args(1))
        fn(name, Seq(str(args(0)), formatArg), out) { a =>
          val s       = a(0).asInstanceOf[String]
          val formats = constant.getOrElse(formatsOf(a(1)))
          if constant.isEmpty && formats.exists(DateTimeFunctions.hasZone) then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"${name} with a time zone specifier requires a constant format")
          formats.iterator.flatMap(f => DateTimeFunctions.strptime(s, f)).nextOption() match
            case Some(v) =>
              v
            case None if failAsNull =>
              null
            case None =>
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(
                  s"Could not parse string \"${s}\" according to format specifier \"${formats
                      .mkString(", ")}\""
                )
        }
      }
    end strptimeFn
    strptimeFn("strptime", failAsNull = false)
    strptimeFn("try_strptime", failAsNull = true)
    reg("now")(exactly(0)) { args =>
      Const(QueryClock.micros(), PType.TimestampTz)
    }
    reg("date_trunc", "datetrunc")(exactly(2)) { args =>
      val unit =
        args.head match
          case Const(v, _) =>
            v.toString
          case _ =>
            throw StatusCode.INVALID_ARGUMENT.newException("date_trunc requires a constant unit")
      val t =
        args(1).ptype match
          case PType.Str =>
            PType.Timestamp
          case PType.TimeT =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException("No function matches date_trunc(VARCHAR, TIME)")
          case other =>
            other
      val in =
        if args(1).ptype == PType.Str then
          CastExpr(args(1), PType.Timestamp)
        else
          args(1)
      // DuckDB returns a timestamp for date inputs truncated to a sub-day unit
      fn("date_trunc", Seq(in), t)(DateBucket(unit)(a => dateTrunc(unit, t, a(0))))
    }
    reg("date_diff", "datediff")(exactly(3)) { args =>
      val unit =
        args.head match
          case Const(v, _) =>
            v.toString
          case _ =>
            throw StatusCode.INVALID_ARGUMENT.newException("date_diff requires a constant unit")
      val t1 = args(1).ptype
      val t2 = args(2).ptype
      fn("date_diff", Seq(args(1), args(2)), PType.Int64)(a =>
        dateDiff(unit, toMicros(t1, a(0)), toMicros(t2, a(1)))
      )
    }
    reg("strftime")(exactly(2)) { args =>
      val t = args.head.ptype
      fn("strftime", Seq(args(0), str(args(1))), PType.Str)(a =>
        strftime(toMicros(t, a(0)), a(1).asInstanceOf[String])
      )
    }
    reg("make_date")(exactly(3)) { args =>
      fn("make_date", args.map(toLong), PType.Date)(a =>
        ValueOps.daysFromCivil(
          a(0).asInstanceOf[Long].toInt,
          a(1).asInstanceOf[Long].toInt,
          a(2).asInstanceOf[Long].toInt
        )
      )
    }
    reg("last_day")(exactly(1)) { args =>
      val t = args.head.ptype
      fn("last_day", args, PType.Date) { a =>
        val d         = Math.floorDiv(toMicros(t, a(0)), ValueOps.MicrosPerDay).toInt
        val (y, m, _) = ValueOps.civilFromDays(d)
        ValueOps.daysFromCivil(y, m, ValueOps.daysInMonth(y, m))
      }
    }
    // Epoch seconds to an instant, rounded to the nearest microsecond as DuckDB does
    reg("to_timestamp")(exactly(1)) { args =>
      fn("to_timestamp", Seq(toDouble(args.head)), PType.TimestampTz)(a =>
        Math.rint(a(0).asInstanceOf[Double] * ValueOps.MicrosPerSecond).toLong
      )
    }
    reg("epoch_ms")(exactly(1)) { args =>
      fn("epoch_ms", Seq(toLong(args.head)), PType.Timestamp)(a => a(0).asInstanceOf[Long] * 1000L)
    }

    // ---- lists ----
    reg("list_value", "list_pack")(atLeast(0)) { args =>
      typedList("list_value", args)
    }
    reg("array_value")(atLeast(1)) { args =>
      typedList("list_value", args)
    }
    def length(args: Seq[VExpr]): VExpr =
      fn("array_length", args, PType.Int64) { a =>
        a(0) match
          case s: Seq[?] =>
            s.size.toLong
          case m: Map[?, ?] =>
            m.size.toLong
          case s: String =>
            s.length.toLong
          case other =>
            throw StatusCode.INVALID_ARGUMENT.newException(s"Not a list: ${other}")
      }
    // As in DuckDB, len counts the characters of a string, but cardinality and array_length don't
    def listLength(name: String)(args: Seq[VExpr]): VExpr =
      if args.head.ptype == PType.Str then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"${name} takes a list or a map, not a string")
      length(args)
    reg("len", "list_length")(exactly(1))(length)
    reg("cardinality")(exactly(1))(listLength("cardinality"))
    reg("array_length")(exactly(1, 2)) { args =>
      if args.size == 1 then
        listLength("array_length")(args)
      else
        OptionalArguments.arrayLength(args(0), args(1))
    }
    reg("list_contains", "array_contains", "list_has", "array_has")(exactly(2)) { args =>
      // A NULL needle is NULL, except in an empty list, which contains nothing
      nullSafeFn("list_contains", args, PType.Bool) { a =>
        if a(0) == null then
          null
        else
          val xs = CollectionArguments.list("list_contains", args.head, a(0))
          if a(1) == null then
            if xs.isEmpty then
              false
            else
              null
          else
            xs.exists(x => x != null && ValueOps.compare(x, a(1)) == 0)
      }
    }
    reg("list_extract", "array_extract", "list_element")(exactly(2)) { args =>
      val element =
        args(0).ptype match
          // A NULL index reads nothing, as DuckDB's NULL-typed result
          case _: PType.ListT if args(1).ptype == PType.Null =>
            PType.Null
          case PType.ListT(e) =>
            e
          case PType.Str =>
            PType.Str
          case PType.AnyT | PType.Null =>
            PType.AnyT
          case other =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"list_extract needs a list or a string, but got ${other.name}")
      fn("list_extract", Seq(args(0), toLong(args(1))), element) { a =>
        a(0) match
          case s: Seq[?] =>
            val i = a(1).asInstanceOf[Long].toInt
            if i >= 1 && i <= s.size then
              s(i - 1)
            else
              null
          case s: String =>
            val i = a(1).asInstanceOf[Long].toInt
            if i >= 1 && i <= s.length then
              s.substring(i - 1, i)
            else
              ""
          case _ =>
            null
      }
    }
    reg("array_to_string", "list_aggr_string", "array_join")(exactly(2)) { args =>
      // A NULL separator joins with ',', as DuckDB's string_agg does
      nullSafeFn("array_to_string", Seq(args(0), str(args(1))), PType.Str)(a =>
        if a(0) == null then
          null
        else
          CollectionArguments
            .list("array_to_string", args.head, a(0))
            .filter(_ != null)
            .map(ValueOps.toStr)
            .mkString(Option(a(1)).fold(",")(_.asInstanceOf[String]))
      )
    }

    reg("list_position", "array_position", "list_indexof", "array_indexof")(exactly(2)) { args =>
      // 1-origin position of the first match, or NULL when absent; a NULL needle finds a NULL
      nullSafeFn("list_position", args, PType.Int64) { a =>
        if a(0) == null then
          null
        else
          val xs = CollectionArguments.list("list_position", args.head, a(0))
          val i  =
            if a(1) == null then
              xs.indexWhere(_ == null)
            else
              xs.indexWhere(x => x != null && ValueOps.compare(x, a(1)) == 0)
          if i < 0 then
            null
          else
            i + 1L
      }
    }

    def listFn(names: String*)(f: (Seq[Any], Array[Any]) => Any): Unit =
      reg(names*)(exactly(1)) { args =>
        fn(names.head, args, sameList(args.head))(a =>
          f(CollectionArguments.list(names.head, args.head, a(0)), a)
        )
      }
    def sortFn(name: String, reverse: Boolean, counts: ArgCount, names: String*): Unit =
      reg(names*)(counts)(args => OptionalArguments.listSort(name, args, reverse))
    sortFn("list_sort", false, exactly(1, 2, 3), "list_sort", "array_sort")
    sortFn("list_sort", false, exactly(1), "sort_array")
    sortFn("list_reverse_sort", true, exactly(1, 2), "list_reverse_sort", "array_reverse_sort")
    listFn("list_reverse", "array_reverse")((s, _) => s.reverse)
    listFn("list_distinct", "array_distinct")((s, _) => s.filter(_ != null).distinct)
    reg("list_concat", "array_concat", "array_cat", "list_cat")(atLeast(0)) { args =>
      // NULL lists are skipped; as in DuckDB, only untyped NULLs alone give NULL
      if args.nonEmpty && args.forall(_.ptype == PType.Null) then
        Const(null, PType.AnyT)
      else
        val (typed, ptype) = concatTyped(args)
        nullSafeFn("list_concat", typed, ptype)(a =>
          a.indices
            .iterator
            .filter(a(_) != null)
            .flatMap(i => CollectionArguments.list("list_concat", typed(i), a(i)))
            .toList
        )
    }
    reg("list_slice", "array_slice")(exactly(3, 4))(OptionalArguments.listSlice)
    def rangeFn(name: String, inclusive: Boolean): Unit =
      reg(name)(exactly(1, 2, 3)) { args =>
        args.headOption.map(_.ptype) match
          // Ranges of dates and timestamps step by an interval, which the engine doesn't
          // implement; with a NULL argument they are NULL
          case Some(t @ (PType.Date | PType.Timestamp | PType.TimestampTz)) =>
            if args.exists(_.ptype == PType.Null) then
              // As DuckDB, a range of dates is one of timestamps
              Const(
                null,
                PType.ListT(
                  if t == PType.Date then
                    PType.Timestamp
                  else
                    t
                )
              )
            else
              throw StatusCode
                .NOT_IMPLEMENTED
                .newException(s"${name} of ${t.name} values is not supported in the engine")
          case _ =>
            longRange(name, inclusive, args)
      }
    def longRange(name: String, inclusive: Boolean, args: Seq[VExpr]): VExpr =
      fn(name, args.map(toLong), PType.ListT(PType.Int64)) { a =>
        val (start, stop) =
          if a.length == 1 then
            (0L, a(0).asInstanceOf[Long])
          else
            (a(0).asInstanceOf[Long], a(1).asInstanceOf[Long])
        val step =
          if a.length == 3 then
            a(2).asInstanceOf[Long]
          else
            1L
        if step == 0 then
          throw StatusCode.INVALID_ARGUMENT.newException(s"${name} step must not be 0")
        if inclusive then
          NumericRange.inclusive(start, stop, step).toList
        else
          NumericRange(start, stop, step).toList
      }
    rangeFn("range", inclusive = false)
    rangeFn("generate_series", inclusive = true)

    // ---- maps ----
    // DuckDB's map(keys, values): keys must be unique and non-NULL, and the lists must align.
    // VectorMap keeps insertion order with constant-time inserts and lookups
    reg("map")(exactly(0, 2)) { args =>
      if args.isEmpty then
        Const(
          scala.collection.immutable.VectorMap.empty[Any, Any],
          PType.MapT(PType.Null, PType.Null)
        )
      else
        val t =
          (args(0).ptype, args(1).ptype) match
            case (PType.ListT(k), PType.ListT(v)) =>
              PType.MapT(k, v)
            case _ =>
              PType.AnyT
        fn("map", args, t) { a =>
          val ks = CollectionArguments.list("map", args(0), a(0))
          val vs = CollectionArguments.list("map", args(1), a(1))
          if ks.size != vs.size then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException("map: the key list does not align with the value list")
          val b    = scala.collection.immutable.VectorMap.newBuilder[Any, Any]
          val seen = scala.collection.mutable.HashSet.empty[Any]
          ks.iterator
            .zip(vs.iterator)
            .foreach { (k, v) =>
              if k == null then
                throw StatusCode.INVALID_ARGUMENT.newException("map: keys must not be NULL")
              if !seen.add(k) then
                throw StatusCode.INVALID_ARGUMENT.newException(s"map: duplicate key ${k}")
              b += k -> v
            }
          b.result()
        }
    }
    reg("map_keys")(exactly(1)) { args =>
      fn("map_keys", args, mapSide(args.head, key = true))(a =>
        CollectionArguments.map("map_keys", args.head, a(0)).keys.toList
      )
    }
    reg("map_values")(exactly(1)) { args =>
      fn("map_values", args, mapSide(args.head, key = false))(a =>
        CollectionArguments.map("map_values", args.head, a(0)).values.toList
      )
    }
    reg("map_contains", "map_contains_key")(exactly(2)) { args =>
      // As list_contains: a NULL key is NULL, except in an empty map
      nullSafeFn("map_contains", args, PType.Bool) { a =>
        if a(0) == null then
          null
        else
          val m = CollectionArguments.map("map_contains", args.head, a(0))
          if a(1) == null then
            if m.isEmpty then
              false
            else
              null
          else
            m.contains(a(1))
      }
    }
    reg("map_extract_value", "element_at")(exactly(2)) { args =>
      val t =
        args.head.ptype match
          case PType.MapT(_, v) =>
            v
          case PType.ListT(e) =>
            e
          case _ =>
            PType.AnyT
      fn("map_extract_value", args, t) { a =>
        a(0) match
          case m: Map[?, ?] =>
            m.asInstanceOf[Map[Any, Any]].getOrElse(a(1), null)
          case s: Seq[?] =>
            val i = ValueOps.toLong(a(1)).toInt
            if i >= 1 && i <= s.size then
              s(i - 1)
            else
              null
          case _ =>
            null
      }
    }

    // ---- floating point ----
    def dblPredicate(names: String*)(f: Double => Boolean): Unit =
      reg(names*)(exactly(1)) { args =>
        args.head.ptype match
          case PType.Float64 =>
            fn(names.head, args, PType.Bool)(a => f(a(0).asInstanceOf[Double]))
          case _ =>
            // Integers and decimals are always finite
            fn(names.head, args, PType.Bool)(_ => f(0.0))
      }
    dblPredicate("isnan")(_.isNaN)
    dblPredicate("isinf")(_.isInfinite)
    dblPredicate("isfinite")(d => !d.isNaN && !d.isInfinite)

    // ---- string similarity ----
    reg("levenshtein", "editdist3")(exactly(2)) { args =>
      fn("levenshtein", args.map(str), PType.Int64)(a =>
        levenshtein(a(0).asInstanceOf[String], a(1).asInstanceOf[String]).toLong
      )
    }

    // ---- hashing ----
    reg("hash")(atLeast(1)) { args =>
      // DuckDB's hash() returns a UBIGINT
      // NULL arguments hash too, as in DuckDB
      nullSafeFn("hash", args, PType.Decimal(20, 0)) { a =>
        val h = DuckDBHash.hashAll(a)
        JBigDecimal(java.lang.Long.toUnsignedString(h))
      }
    }

    // ---- timestamps ----
    reg("make_timestamp")(exactly(1, 6)) { args =>
      if args.size == 1 then
        fn("make_timestamp", Seq(toLong(args.head)), PType.Timestamp)(a => a(0))
      else
        fn("make_timestamp", args.take(5).map(toLong) :+ toDouble(args(5)), PType.Timestamp) { a =>
          def i(k: Int): Int = a(k).asInstanceOf[Long].toInt
          val seconds        = a(5).asInstanceOf[Double]
          if seconds.isNaN || seconds.isInfinite then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException("Time out of range: seconds must be a finite number")
          val day = ValueOps.daysFromCivil(i(0), i(1), i(2)).toLong
          day * ValueOps.MicrosPerDay +
            (
              i(3) * 3600L + i(4) * 60L
            ) * ValueOps.MicrosPerSecond +
            math.round(seconds * ValueOps.MicrosPerSecond)
        }
    }

    // ---- JSON ----
    // An integer path is an index of an array: json_extract('[1, 2]', 1)
    def jsonPathArgs(args: Seq[VExpr]): Seq[VExpr] = Seq(
      str(args(0)),
      if args(1).ptype.isIntegral then
        toLong(args(1))
      else
        str(args(1))
    )
    reg("json_value")(exactly(2)) { args =>
      // A scalar, unquoted as standard SQL's JSON_VALUE returns it: NULL for an object or array
      fn("json_value", jsonPathArgs(args), PType.Str) { a =>
        JsonPath.extract(a(0).asInstanceOf[String], JsonPath.pathOf(a(1))) match
          case Some(_: wvlet.uni.json.JSON.JSONObject | _: wvlet.uni.json.JSON.JSONArray) |
              Some(_: wvlet.uni.json.JSON.JSONNull) | None =>
            null
          case Some(s: wvlet.uni.json.JSON.JSONString) =>
            s.v
          case Some(v) =>
            v.toJSON
      }
    }
    reg("json_extract_string", "json_extract_path_text")(exactly(2)) { args =>
      fn("json_extract_string", jsonPathArgs(args), PType.Str) { a =>
        JsonPath.extract(a(0).asInstanceOf[String], JsonPath.pathOf(a(1))) match
          case Some(s: wvlet.uni.json.JSON.JSONString) =>
            s.v
          case Some(_: wvlet.uni.json.JSON.JSONNull) | None =>
            null
          case Some(other) =>
            other.toJSON
      }
    }
    reg("to_json")(exactly(1)) { args =>
      val t = args.head.ptype
      fn("to_json", args, PType.Str)(a => JsonText.of(a(0), t))
    }
    reg("json_extract", "json_extract_path")(exactly(2)) { args =>
      fn("json_extract", jsonPathArgs(args), PType.Str) { a =>
        JsonPath.extract(a(0).asInstanceOf[String], JsonPath.pathOf(a(1))).map(_.toJSON).orNull
      }
    }

    m.result()

  end registry

  /** DuckDB's name of the type `t`, as typeof prints it */
  def sqlTypeName(t: PType): String =
    t match
      case PType.Bool =>
        "BOOLEAN"
      case PType.Int32 =>
        "INTEGER"
      case PType.Int64 =>
        "BIGINT"
      case PType.Float64 =>
        "DOUBLE"
      case PType.Str =>
        "VARCHAR"
      case PType.Date =>
        "DATE"
      case PType.Timestamp =>
        "TIMESTAMP"
      case PType.TimestampTz =>
        "TIMESTAMP WITH TIME ZONE"
      case PType.TimeT =>
        "TIME"
      case PType.IntervalT =>
        "INTERVAL"
      case PType.BinaryT =>
        "BLOB"
      case PType.Null =>
        "\"NULL\""
      case PType.Decimal(p, s) =>
        s"DECIMAL(${p},${s})"
      case PType.ListT(e) =>
        s"${sqlTypeName(e)}[]"
      case PType.StructT(fields) =>
        def fieldName(n: String) =
          if n.nonEmpty &&
            (n.head.isLetter || n.head == '_') && n.forall(c => c.isLetterOrDigit || c == '_')
          then
            n
          else
            s"\"${n.replace("\"", "\"\"")}\""
        fields.map((n, ft) => s"${fieldName(n)} ${sqlTypeName(ft)}").mkString("STRUCT(", ", ", ")")
      case PType.MapT(k, v) =>
        s"MAP(${sqlTypeName(k)}, ${sqlTypeName(v)})"
      case PType.AnyT =>
        t.name

end ScalarFunctions

/** A small MD5 implementation so the engine has no platform-specific digest dependency */
object MD5:
  private val S = Array(
    7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9,
    14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15, 21,
    6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21
  )

  private val K =
    Array.tabulate(64)(i =>
      (
        math.abs(math.sin(i + 1.0)) * 4294967296.0
      ).toLong.toInt
    )

  def hex(s: String): String = hex(s.getBytes("UTF-8"))

  /** Lowercase hex MD5 digest of `msg` */
  def hex(msg: Array[Byte]): String =
    val bitLen = msg.length.toLong * 8
    val padLen =
      (
        (
          msg.length + 8
        ) / 64 + 1
      ) * 64
    val buf = new Array[Byte](padLen)
    System.arraycopy(msg, 0, buf, 0, msg.length)
    buf(msg.length) = 0x80.toByte
    var i = 0
    while i < 8 do
      buf(padLen - 8 + i) =
        (
          (
            bitLen >>> (8 * i)
          ) & 0xff
        ).toByte
      i += 1
    var a0    = 0x67452301
    var b0    = 0xefcdab89.toInt
    var c0    = 0x98badcfe.toInt
    var d0    = 0x10325476
    var chunk = 0
    while chunk < padLen do
      val m =
        Array.tabulate(16) { j =>
          val o = chunk + j * 4
          (
            buf(o) & 0xff
          ) |
            (
              (
                buf(o + 1) & 0xff
              ) << 8
            ) |
            (
              (
                buf(o + 2) & 0xff
              ) << 16
            ) |
            (
              (
                buf(o + 3) & 0xff
              ) << 24
            )
        }
      var a = a0
      var b = b0
      var c = c0
      var d = d0
      var k = 0
      while k < 64 do
        var f = 0
        var g = 0
        if k < 16 then
          f =
            (
              b & c
            ) | (~b & d)
          g = k
        else if k < 32 then
          f =
            (
              d & b
            ) | (~d & c)
          g =
            (
              5 * k + 1
            ) % 16
        else if k < 48 then
          f = b ^ c ^ d
          g =
            (
              3 * k + 5
            ) % 16
        else
          f = c ^ (b | ~d)
          g =
            (
              7 * k
            ) % 16
        val tmp = d
        d = c
        c = b
        b = b + Integer.rotateLeft(a + f + K(k) + m(g), S(k))
        a = tmp
        k += 1
      end while
      a0 += a
      b0 += b
      c0 += c
      d0 += d
      chunk += 64
    end while
    val sb = StringBuilder()
    for v <- Seq(a0, b0, c0, d0) do
      var j = 0
      while j < 4 do
        val byte =
          (
            v >>> (8 * j)
          ) & 0xff
        sb.append(f"${byte}%02x")
        j += 1
    sb.toString

  end hex

end MD5

/** A subset of JSONPath (`$.a.b[0]`) for json_extract functions */
object JsonPath:
  import wvlet.uni.json.JSON
  import wvlet.uni.json.JSON.*

  // Words DuckDB's JSON reader takes as numbers
  private val nonFinite = Set("nan", "-nan", "inf", "-inf", "infinity", "-infinity")

  /** `json` when it parses as JSON, else an error, or NULL for TRY_CAST */
  def validated(json: String, tryCast: Boolean): String =
    val ok =
      nonFinite.contains(json.trim.toLowerCase) || (
        json.trim.nonEmpty && (
          try
            JSON.parseAny(json)
            true
          catch
            case _: Exception =>
              false
        )
      )
    if ok then
      json
    else if tryCast then
      null
    else
      throw StatusCode.INVALID_ARGUMENT.newException(s"Malformed JSON: ${json}")

  def extract(json: String, path: String): Option[JSONValue] =
    val doc =
      try
        JSON.parseAny(json)
      catch
        case _: Exception =>
          throw StatusCode.INVALID_ARGUMENT.newException(s"Malformed JSON: ${json}")
    val pointer = path.startsWith("/")
    steps(path).foldLeft(Option(doc)) { (cur, step) =>
      cur.flatMap { v =>
        (v, step) match
          case (o: JSONObject, Left(key)) =>
            o.v.find(_._1 == key).map(_._2)
          case (a: JSONArray, Right(i)) =>
            val idx =
              if i < 0 then
                a.v.size + i
              else
                i
            a.v.lift(idx)
          // A JSON pointer segment of digits indexes arrays: /items/0
          case (a: JSONArray, Left(key)) if pointer && key.nonEmpty && key.forall(_.isDigit) =>
            a.v.lift(key.toInt)
          case _ =>
            None
      }
    }

  /** The path of an argument: an integer `i` is `$[i]`, or `$[#-n]` for `-n` */
  def pathOf(arg: Any): String =
    arg match
      // An index no array can have misses, as in DuckDB
      case i: Long if i < Int.MinValue || i > Int.MaxValue =>
        s"$$[${Int.MaxValue}]"
      case i: Long if i < 0 =>
        s"$$[#${i}]"
      case i: Long =>
        s"$$[${i}]"
      case s =>
        s.asInstanceOf[String]

  private def steps(path: String): List[Either[String, Int]] =
    val p =
      if path.isEmpty then
        // DuckDB reads an empty path as the whole document
        return Nil
      else if path.startsWith("$") then
        path.drop(1)
      else if path.startsWith("/") then
        // JSON pointer (RFC 6901): ~1 is '/', ~0 is '~'
        return path
          .drop(1)
          .split("/", -1)
          .toList
          .map(s => Left(s.replace("~1", "/").replace("~0", "~")))
      else
        "." + path
    val out = List.newBuilder[Either[String, Int]]
    var i   = 0
    while i < p.length do
      p.charAt(i) match
        case '.' if i + 1 < p.length && p.charAt(i + 1) == '"' =>
          // A quoted key may hold dots and brackets: $."a.b", with \" for a quote
          val key = StringBuilder()
          var j   = i + 2
          while j < p.length && p.charAt(j) != '"' do
            if p.charAt(j) == '\\' && j + 1 < p.length then
              j += 1
            key += p.charAt(j)
            j += 1
          if j >= p.length then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"JSON path error near '${p.substring(i)}'")
          out += Left(key.result())
          i = j + 1
        case '.' =>
          val end0 = p.indexWhere(c => c == '.' || c == '[', i + 1)
          val end  =
            if end0 < 0 then
              p.length
            else
              end0
          val key = p.substring(i + 1, end)
          if key.isEmpty && (end == p.length || p.charAt(end) != '.') then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"JSON path error near '${p.substring(i)}'")
          if key == "*" || key == "**" || key.isEmpty then
            // `$.*` and `$..b` select several values, as a list
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(s"JSON path wildcards are not supported: ${path}")
          out += Left(key)
          i = end
        case '[' =>
          val end = p.indexOf(']', i)
          if end < 0 then
            throw StatusCode.INVALID_ARGUMENT.newException(s"Unsupported JSON path: ${path}")
          val tok                   = p.substring(i + 1, end).trim
          def index(s: String): Int = s
            .toIntOption
            .getOrElse(
              throw StatusCode.INVALID_ARGUMENT.newException(s"Unsupported JSON path: ${path}")
            )
          if tok == "*" then
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(s"JSON path wildcards are not supported: ${path}")
          else if tok.startsWith("\"") || tok.startsWith("'") then
            out += Left(tok.drop(1).dropRight(1))
          else if tok.startsWith("#-") then
            out += Right(-index(tok.drop(2)))
          else
            out += Right(index(tok))
          i = end + 1
        case _ =>
          throw StatusCode.INVALID_ARGUMENT.newException(s"Unsupported JSON path: ${path}")
    end while
    out.result()

  end steps

end JsonPath
