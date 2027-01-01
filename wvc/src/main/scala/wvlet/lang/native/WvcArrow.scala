package wvlet.lang.native

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.udf.JsonUserFunction
import wvlet.lang.engine.udf.UserFunction
import wvlet.lang.engine.udf.UserFunctionParam
import wvlet.lang.engine.udf.UserTableFunction
import wvlet.lang.engine.vector.*

import java.nio.charset.StandardCharsets
import scala.scalanative.libc.stdlib
import scala.scalanative.libc.string
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*

/**
  * User-defined functions whose host speaks the Arrow C Data Interface
  * (`wvlet_engine_create_arrow_function`). The engine exports each batch as a struct array with one
  * child per parameter; the host answers with one array of the return type (scalar), or a struct
  * whose first child is the input row of each output row (int32 or int64, ascending) and the rest
  * the declared columns (table).
  *
  * Types map to Arrow formats one to one ([[formatOf]]); strings may also come back as large
  * strings. Exported batches own malloc'd memory freed by C release callbacks (`wvlet_udf.c`), so a
  * host may keep them past the call.
  */
private[native] object WvcArrow:
  type ArrowSchema = CStruct9[CString, CString, CString, Long, Long, Ptr[Ptr[Byte]], Ptr[Byte], Ptr[
    Byte
  ], Ptr[Byte]]

  type ArrowArray = CStruct10[Long, Long, Long, Long, Long, Ptr[Ptr[Byte]], Ptr[Ptr[Byte]], Ptr[
    Byte
  ], Ptr[Byte], Ptr[Byte]]

  private val FlagNullable = 2L

  /** The Arrow format of a type that functions take and return */
  def formatOf(t: PType): String =
    t match
      case PType.Bool =>
        "b"
      case PType.Int32 =>
        "i"
      case PType.Int64 =>
        "l"
      case PType.Float64 =>
        "g"
      case PType.Str =>
        "u"
      case PType.Date =>
        "tdD"
      case PType.Timestamp =>
        "tsu:"
      case other =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"No Arrow format for ${other.name}")

  /** The function a JSON spec declares, computing each batch with an Arrow `callback` */
  def function(specJson: String, callback: Ptr[Byte], userData: Ptr[Byte]): UserFunction =
    val spec        = JsonUserFunction.parseSpec(specJson)
    lazy val params = spec.params.map((n, t) => UserFunctionParam(n, t))
    spec.returns match
      case Some(returnType) =>
        lazy val t = UserFunctionParam("", returnType).ptype
        UserFunction.scalar(spec.name, spec.params, returnType, spec.deterministic) {
          (args, rows) =>
            call(params, args, rows, callback, userData) { (out, schema) =>
              val n = out._1
              if n != rows then
                throw error(spec.name, s"${n} values for ${rows} rows")
              column(spec.name, "values", out, schema, t, 0L, rows)
            }
        }
      case None =>
        val columns      = spec.columns.get
        lazy val colDefs = columns.map((n, t) => UserFunctionParam(n, t))
        UserFunction.table(spec.name, spec.params, columns, spec.deterministic) { (args, rows) =>
          call(params, args, rows, callback, userData) { (out, schema) =>
            tableRows(spec.name, out, schema, colDefs, rows)
          }
        }

  end function

  private def call[A](
      params: Seq[UserFunctionParam],
      args: IndexedSeq[Vec],
      rows: Int,
      callback: Ptr[Byte],
      userData: Ptr[Byte]
  )(read: (Ptr[ArrowArray], Ptr[ArrowSchema]) => A): A =
    val batch       = calloc[ArrowArray]()
    val batchSchema = calloc[ArrowSchema]()
    val out         = calloc[ArrowArray]()
    val outSchema   = calloc[ArrowSchema]()
    try
      try
        exportBatch(params, args, rows, batch, batchSchema)
      catch
        case e: Throwable =>
          WvcArrowExtern.wvlet_internal_arrow_release(batch, batchSchema)
          throw e
      val err = WvcArrowExtern.wvlet_internal_call_arrow_function(
        callback,
        userData,
        batch,
        batchSchema,
        out,
        outSchema
      )
      if err != null then
        val msg = fromCString(err, StandardCharsets.UTF_8)
        stdlib.free(err)
        throw RuntimeException(
          if msg.isEmpty then
            "set no answer; a callback fills its output arrays or calls wvlet_function_set_error"
          else
            msg
        )
      try read(out, outSchema)
      finally WvcArrowExtern.wvlet_internal_arrow_release(out, outSchema)
    finally
      stdlib.free(batch)
      stdlib.free(batchSchema)
      stdlib.free(out)
      stdlib.free(outSchema)
    end try

  end call

  private def calloc[T](n: Int = 1)(using tag: Tag[T]): Ptr[T] = stdlib
    .calloc(math.max(n, 1), tag.size)
    .asInstanceOf[Ptr[T]]

  private def malloc(bytes: Long): Ptr[Byte] = stdlib.malloc(math.max(bytes, 1L).toCSize)

  private def cstring(s: String): CString = WvcLib.toCString(s)

  private def exportBatch(
      params: Seq[UserFunctionParam],
      args: IndexedSeq[Vec],
      rows: Int,
      array: Ptr[ArrowArray],
      schema: Ptr[ArrowSchema]
  ): Unit =
    val n = params.size
    // Release callbacks first, so a batch that fails half-way is freed by them
    schema._4 = 0L
    schema._5 = n.toLong
    schema._6 = calloc[Ptr[Byte]](n)
    schema._8 = WvcArrowExtern.wvlet_internal_arrow_schema_release()
    schema._1 = cstring("+s")
    schema._2 = cstring("")
    array._1 = rows.toLong
    array._4 = 1L
    array._6 = calloc[Ptr[Byte]](1)
    array._5 = n.toLong
    array._7 = calloc[Ptr[Byte]](n)
    array._9 = WvcArrowExtern.wvlet_internal_arrow_array_release()
    var i = 0
    while i < n do
      val t           = params(i).ptype
      val childSchema = calloc[ArrowSchema]()
      schema._6(i) = childSchema.asInstanceOf[Ptr[Byte]]
      childSchema._8 = WvcArrowExtern.wvlet_internal_arrow_schema_release()
      childSchema._1 = cstring(formatOf(t))
      childSchema._2 = cstring(params(i).name)
      childSchema._4 = FlagNullable
      val child = calloc[ArrowArray]()
      array._7(i) = child.asInstanceOf[Ptr[Byte]]
      exportColumn(args(i), t, rows, child)
      i += 1

  end exportBatch

  private def exportColumn(v: Vec, t: PType, rows: Int, array: Ptr[ArrowArray]): Unit =
    val nBuffers =
      if t == PType.Str then
        3
      else
        2
    array._4 = nBuffers.toLong
    array._6 = calloc[Ptr[Byte]](nBuffers)
    array._9 = WvcArrowExtern.wvlet_internal_arrow_array_release()
    array._1 = rows.toLong
    val buffers = array._6
    if v.hasNulls then
      val bits  = calloc[Byte]((rows + 7) / 8)
      var nulls = 0L
      var i     = 0
      while i < rows do
        if v.isNull(i) then
          nulls += 1
        else
          bits(i >> 3) = (bits(i >> 3) | (1 << (i & 7))).toByte
        i += 1
      buffers(0) = bits
      array._2 = nulls
    t match
      case PType.Bool =>
        val bits = calloc[Byte]((rows + 7) / 8)
        buffers(1) = bits
        v match
          case bv: BoolVec =>
            var i = 0
            while i < rows do
              if bv.values(i) then
                bits(i >> 3) = (bits(i >> 3) | (1 << (i & 7))).toByte
              i += 1
          case _ =>
            var i = 0
            while i < rows do
              if !v.isNull(i) && v.get(i).asInstanceOf[Boolean] then
                bits(i >> 3) = (bits(i >> 3) | (1 << (i & 7))).toByte
              i += 1
      case PType.Int32 | PType.Date =>
        val data = malloc(rows * 4L)
        buffers(1) = data
        v match
          case iv: IntVec if rows > 0 =>
            string.memcpy(data, iv.values.at(0).asInstanceOf[Ptr[Byte]], (rows * 4L).toCSize)
          case _ =>
            val p = data.asInstanceOf[Ptr[Int]]
            var i = 0
            while i < rows do
              p(i) =
                if v.isNull(i) then
                  0
                else
                  v.get(i).asInstanceOf[Int]
              i += 1
      case PType.Int64 | PType.Timestamp =>
        val data = malloc(rows * 8L)
        buffers(1) = data
        v match
          case lv: LongVec if rows > 0 =>
            string.memcpy(data, lv.values.at(0).asInstanceOf[Ptr[Byte]], (rows * 8L).toCSize)
          case _ =>
            val p = data.asInstanceOf[Ptr[Long]]
            var i = 0
            while i < rows do
              p(i) =
                if v.isNull(i) then
                  0L
                else
                  v.get(i).asInstanceOf[Long]
              i += 1
      case PType.Float64 =>
        val data = malloc(rows * 8L)
        buffers(1) = data
        v match
          case dv: DoubleVec if rows > 0 =>
            string.memcpy(data, dv.values.at(0).asInstanceOf[Ptr[Byte]], (rows * 8L).toCSize)
          case _ =>
            val p = data.asInstanceOf[Ptr[Double]]
            var i = 0
            while i < rows do
              p(i) =
                if v.isNull(i) then
                  0.0
                else
                  v.get(i).asInstanceOf[Double]
              i += 1
      case PType.Str =>
        exportStrings(v, rows, buffers)
      case other =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"No Arrow format for ${other.name}")
    end match

  end exportColumn

  /**
    * The offsets and UTF-8 data of a string column. Rows held as bytes are copied as they are;
    * Strings are encoded here, as the charset encoder allocates per row
    */
  private def exportStrings(v: Vec, rows: Int, buffers: Ptr[Ptr[Byte]]): Unit =
    val offsets = malloc((rows + 1) * 4L).asInstanceOf[Ptr[Int]]
    buffers(1) = offsets.asInstanceOf[Ptr[Byte]]
    val hb =
      v match
        case sv: StrVec =>
          sv.bytesView
        case _ =>
          null
    if hb != null then
      var total = 0L
      var i     = 0
      while i < rows do
        val r = hb.rowOf(i)
        if r >= 0 && !v.isNull(i) then
          total += hb.offsets(r + 1) - hb.offsets(r)
        i += 1
      checkSize(total)
      val data = malloc(total)
      buffers(2) = data
      var off = 0
      i = 0
      while i < rows do
        offsets(i) = off
        val r = hb.rowOf(i)
        if r >= 0 && !v.isNull(i) then
          val from = hb.offsets(r)
          val len  = hb.offsets(r + 1) - from
          if len > 0 then
            string.memcpy(data + off, hb.data.at(from), len.toCSize)
            off += len
        i += 1
      offsets(rows) = off
    else
      val strs  = new Array[String](rows)
      var total = 0L
      var i     = 0
      while i < rows do
        if !v.isNull(i) then
          val s = v.get(i).asInstanceOf[String]
          strs(i) = s
          total += utf8Length(s)
        i += 1
      checkSize(total)
      val data = malloc(total)
      buffers(2) = data
      var off = 0
      i = 0
      while i < rows do
        offsets(i) = off
        val s = strs(i)
        if s != null then
          off = writeUtf8(s, data, off)
        i += 1
      offsets(rows) = off
    end if

  end exportStrings

  private def checkSize(total: Long): Unit =
    if total > Int.MaxValue then
      throw StatusCode
        .UDF_ERROR
        .newException(s"A batch of ${total} string bytes is too large for an Arrow string column")

  private def utf8Length(s: String): Long =
    var n = 0L
    var i = 0
    while i < s.length do
      val c = s.charAt(i)
      if c < 0x80 then
        n += 1
      else if c < 0x800 then
        n += 2
      else if Character.isHighSurrogate(c) && i + 1 < s.length &&
        Character.isLowSurrogate(s.charAt(i + 1))
      then
        n += 4
        i += 1
      else if Character.isSurrogate(c) then
        n += 1
      else
        n += 3
      i += 1
    n

  /** Write `s` as UTF-8 at `p + off` (an unpaired surrogate as '?'), returning the end offset */
  private def writeUtf8(s: String, p: Ptr[Byte], off: Int): Int =
    var o = off
    var i = 0
    while i < s.length do
      val c = s.charAt(i)
      if c < 0x80 then
        p(o) = c.toByte
        o += 1
      else if c < 0x800 then
        p(o) = (0xc0 | (c >> 6)).toByte
        p(o + 1) = (0x80 | (c & 0x3f)).toByte
        o += 2
      else if Character.isHighSurrogate(c) && i + 1 < s.length &&
        Character.isLowSurrogate(s.charAt(i + 1))
      then
        val cp = Character.toCodePoint(c, s.charAt(i + 1))
        p(o) = (0xf0 | (cp >> 18)).toByte
        p(o + 1) = (0x80 | ((cp >> 12) & 0x3f)).toByte
        p(o + 2) = (0x80 | ((cp >> 6) & 0x3f)).toByte
        p(o + 3) = (0x80 | (cp & 0x3f)).toByte
        o += 4
        i += 1
      else if Character.isSurrogate(c) then
        p(o) = '?'.toByte
        o += 1
      else
        p(o) = (0xe0 | (c >> 12)).toByte
        p(o + 1) = (0x80 | ((c >> 6) & 0x3f)).toByte
        p(o + 2) = (0x80 | (c & 0x3f)).toByte
        o += 3
      i += 1
    o

  end writeUtf8

  private def error(name: String, what: String): WvletLangException = StatusCode
    .UDF_ERROR
    .newException(s"User-defined function ${name} returned ${what}")

  private def bit(p: Ptr[Byte], i: Long): Boolean = (p((i >> 3).toInt) & (1 << (i & 7).toInt)) != 0

  /**
    * The vector of `length` values of child `array`, starting at row `parentOffset` (a struct's
    * offset applies to its children)
    */
  private def column(
      name: String,
      what: String,
      array: Ptr[ArrowArray],
      schema: Ptr[ArrowSchema],
      t: PType,
      parentOffset: Long,
      length: Int
  ): Vec =
    val format   = fromCString(schema._1)
    val expected = formatOf(t)
    val accepted = format == expected || (t == PType.Str && format == "U")
    if !accepted then
      throw error(
        name,
        s"${what} of Arrow format '${format}' for ${t.name}; cast them to format '${expected}'"
      )
    if schema._7 != null then
      throw error(name, s"dictionary-encoded ${what}; decode them first")
    val offset = parentOffset + array._3
    // A child's length counts its parent's offset, not its own
    if array._1 < parentOffset + length then
      throw error(name, s"${array._1} ${what} for ${length} rows")
    val buffers  = array._6
    val validity = buffers(0)
    val nulls    =
      if validity == null || array._2 == 0 then
        null
      else
        val ns  = new Array[Boolean](length)
        var any = false
        var i   = 0
        while i < length do
          if !bit(validity, offset + i) then
            ns(i) = true
            any = true
          i += 1
        if any then
          ns
        else
          null
    t match
      case PType.Bool =>
        val data   = buffers(1)
        val values = new Array[Boolean](length)
        var i      = 0
        while i < length do
          values(i) = bit(data, offset + i)
          i += 1
        BoolVec(values, nulls)
      case PType.Int32 | PType.Date =>
        val values = new Array[Int](length)
        if length > 0 then
          string.memcpy(
            values.at(0).asInstanceOf[Ptr[Byte]],
            buffers(1) + offset * 4,
            (length * 4L).toCSize
          )
        IntVec(t, values, nulls)
      case PType.Int64 | PType.Timestamp =>
        val values = new Array[Long](length)
        if length > 0 then
          string.memcpy(
            values.at(0).asInstanceOf[Ptr[Byte]],
            buffers(1) + offset * 8,
            (length * 8L).toCSize
          )
        LongVec(t, values, nulls)
      case PType.Float64 =>
        val values = new Array[Double](length)
        if length > 0 then
          string.memcpy(
            values.at(0).asInstanceOf[Ptr[Byte]],
            buffers(1) + offset * 8,
            (length * 8L).toCSize
          )
        DoubleVec(values, nulls)
      case _ if length == 0 =>
        // Its buffers may be NULL
        StrVec.ofBytes(Array.empty[Byte], new Array[Int](1), nulls, 0)
      case _ =>
        val large                   = format == "U"
        def offsetAt(i: Long): Long =
          if large then
            buffers(1).asInstanceOf[Ptr[Long]](i.toInt)
          else
            buffers(1).asInstanceOf[Ptr[Int]](i.toInt).toLong
        val base = offsetAt(offset)
        val size = offsetAt(offset + length) - base
        if size < 0 || size > Int.MaxValue then
          throw error(name, s"string offsets out of order in ${what}")
        val offsets = new Array[Int](length + 1)
        var i       = 0
        while i <= length do
          val o = offsetAt(offset + i) - base
          if o < 0 || o > size || (i > 0 && o < offsets(i - 1)) then
            throw error(name, s"string offsets out of order in ${what}")
          offsets(i) = o.toInt
          i += 1
        val bytes = new Array[Byte](size.toInt)
        if size > 0 then
          string.memcpy(bytes.at(0), buffers(2) + base, size.toCSize)
        StrVec.ofBytes(bytes, offsets, nulls, length)
    end match

  end column

  private def tableRows(
      name: String,
      out: Ptr[ArrowArray],
      schema: Ptr[ArrowSchema],
      columns: Seq[UserFunctionParam],
      rows: Int
  ): UserTableFunction.Rows =
    val format = fromCString(schema._1)
    if format != "+s" then
      throw error(name, s"Arrow format '${format}' instead of a struct ('+s') of rows")
    if out._5 != columns.size + 1 || schema._5 != columns.size + 1 then
      throw error(
        name,
        s"${out._5 - 1} columns for ${columns.size} columns; the first child is the input row"
      )
    val length = out._1
    if length > Int.MaxValue then
      throw error(name, s"${length} rows")
    val n           = length.toInt
    val offset      = out._3
    val arrays      = out._7
    val schemas     = schema._6
    val childArray  = (i: Int) => arrays(i).asInstanceOf[Ptr[ArrowArray]]
    val childSchema = (i: Int) => schemas(i).asInstanceOf[Ptr[ArrowSchema]]
    val inputFormat = fromCString(childSchema(0)._1)
    val inputType   =
      inputFormat match
        case "i" =>
          PType.Int32
        case "l" =>
          PType.Int64
        case other =>
          throw error(name, s"input rows of Arrow format '${other}'; give int32 or int64 rows")
    val input = column(name, "input rows", childArray(0), childSchema(0), inputType, offset, n)
    if input.hasNulls then
      throw error(name, "a null input row")
    val inputRows = new Array[Int](n)
    var i         = 0
    while i < n do
      val r =
        input match
          case iv: IntVec =>
            iv.values(i).toLong
          case lv: LongVec =>
            lv.values(i)
          case _ =>
            -1L
      // UserFunctionCalls checks the range and order
      inputRows(i) =
        if r < 0 || r > Int.MaxValue then
          -1
        else
          r.toInt
      i += 1
    val vecs = columns
      .indices
      .map { j =>
        column(
          name,
          s"column ${columns(j).name}",
          childArray(j + 1),
          childSchema(j + 1),
          columns(j).ptype,
          offset,
          n
        )
      }
    UserTableFunction.Rows(inputRows, vecs)

  end tableRows

end WvcArrow

/** The C side of Arrow function calls, in `scala-native/wvlet_udf.c` */
@extern
private object WvcArrowExtern:
  def wvlet_internal_arrow_schema_release(): Ptr[Byte] = extern
  def wvlet_internal_arrow_array_release(): Ptr[Byte]  = extern

  // Blocking: the host's callback and release may wait (e.g. for Python's GIL)
  @blocking
  def wvlet_internal_call_arrow_function(
      callback: Ptr[Byte],
      userData: Ptr[Byte],
      batch: Ptr[WvcArrow.ArrowArray],
      batchSchema: Ptr[WvcArrow.ArrowSchema],
      out: Ptr[WvcArrow.ArrowArray],
      outSchema: Ptr[WvcArrow.ArrowSchema]
  ): CString = extern

  @blocking
  def wvlet_internal_arrow_release(
      array: Ptr[WvcArrow.ArrowArray],
      schema: Ptr[WvcArrow.ArrowSchema]
  ): Unit = extern
