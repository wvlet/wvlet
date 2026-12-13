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
package wvlet.lang.runner

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.parser.ScannerConfig
import wvlet.lang.compiler.parser.WvletScanner
import wvlet.lang.compiler.parser.WvletToken
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.LogicalPlan

import scala.util.control.NonFatal

/** A literal of a statement that a cached plan binds: its token kind, source range, and text */
case class StatementSlot(token: WvletToken, offset: Int, length: Int, str: String):
  private def isString: Boolean =
    token == WvletToken.SINGLE_QUOTE_STRING || token == WvletToken.DOUBLE_QUOTE_STRING

  /** Whether a statement of the same shape may have another character than `c` in this slot */
  def varies(c: Char): Boolean = c.isDigit || isString && c < 128 && c.isLetter

  /** The start of the slot's literal in the source: a string starts at its opening quote */
  def literalStart: Int =
    if isString then
      offset - 1
    else
      offset

  /** The literal node the parser makes of this slot, at `span` */
  def literal(span: wvlet.lang.api.Span): Option[Literal] =
    token match
      case WvletToken.INTEGER_LITERAL =>
        Some(Literal.ofInteger(str.replace("_", ""), str, span))
      case WvletToken.DOUBLE_LITERAL =>
        str.toDoubleOption.map(DoubleLiteral(_, str, span))
      case WvletToken.DECIMAL_LITERAL =>
        Some(DecimalLiteral(str.replace("_", ""), str, span))
      case WvletToken.SINGLE_QUOTE_STRING =>
        Some(SingleQuoteString(str, span))
      case WvletToken.DOUBLE_QUOTE_STRING =>
        Some(DoubleQuoteString(str, span))
      case _ =>
        None

  /** Whether `l` is the literal the parser makes of a slot of this kind */
  def sameKind(l: Literal): Boolean =
    (token, l) match
      case (WvletToken.INTEGER_LITERAL, _: LongLiteral) =>
        true
      case (WvletToken.DOUBLE_LITERAL, _: DoubleLiteral) =>
        true
      case (WvletToken.DECIMAL_LITERAL, _: DecimalLiteral) =>
        true
      case (WvletToken.SINGLE_QUOTE_STRING, _: SingleQuoteString) =>
        true
      case (WvletToken.DOUBLE_QUOTE_STRING, _: DoubleQuoteString) =>
        true
      case _ =>
        false

end StatementSlot

/**
  * The shape of a statement: its text with the characters of each literal masked, so statements
  * that differ only in literal values of the same length share a shape, and with it the source
  * spans of their plans
  */
case class StatementShape(text: String, key: String, slots: IndexedSeq[StatementSlot]):
  /** The text with each slot's letters and digits changed, keeping its length */
  def perturbed: StatementShape =
    val b = StringBuilder(text)
    slots.foreach { s =>
      (s.offset until s.offset + s.length)
        .filter(i => s.varies(b.charAt(i)))
        .foreach(i => b.setCharAt(i, StatementShape.next(b.charAt(i))))
    }
    StatementShape.of(b.result()).getOrElse(this)

object StatementShape:
  private val mask = '\u0001'

  private def next(c: Char): Char =
    c match
      case '9' =>
        '0'
      case 'z' =>
        'a'
      case 'Z' =>
        'A'
      case c =>
        (c + 1).toChar

  /** The shape of `text`, or None when it doesn't scan */
  def of(text: String): Option[StatementShape] =
    try
      val scanner = WvletScanner(
        SourceFile.fromWvletString(text),
        ScannerConfig(skipComments = true, reportErrorToken = true)
      )
      val slots      = IndexedSeq.newBuilder[StatementSlot]
      val key        = StringBuilder(text)
      var lastOffset = -1
      var t          = scanner.nextToken()
      while t.token != WvletToken.EOF do
        if t.token == WvletToken.ERROR || t.offset <= lastOffset then
          return None
        lastOffset = t.offset
        slotOf(text, t.token, t.offset, t.length, t.str).foreach { s =>
          slots += s
          (s.offset until s.offset + s.length)
            .filter(i => s.varies(text.charAt(i)))
            .foreach(i => key.setCharAt(i, mask))
        }
        t = scanner.nextToken()
      Some(StatementShape(text, key.result(), slots.result()))
    catch
      case NonFatal(_) =>
        None

  // A literal whose value a cached plan can bind: a number, or a quoted string whose text is its
  // value (no escapes) and has a letter or digit to vary. The slot covers the characters that vary
  private def slotOf(
      text: String,
      token: WvletToken,
      offset: Int,
      length: Int,
      str: String
  ): Option[StatementSlot] =
    token match
      case WvletToken.INTEGER_LITERAL | WvletToken.DOUBLE_LITERAL | WvletToken.DECIMAL_LITERAL
          if text.substring(offset, offset + length) == str =>
        Some(StatementSlot(token, offset, length, str))
      case WvletToken.SINGLE_QUOTE_STRING | WvletToken.DOUBLE_QUOTE_STRING
          if length >= 2 && text.substring(offset + 1, offset + length - 1) == str &&
            str.exists(c => c < 128 && c.isLetterOrDigit) =>
        Some(StatementSlot(token, offset + 1, length - 2, str))
      case _ =>
        None

end StatementShape

/**
  * Compiled plans of statements by shape, so a statement that differs from an earlier one only in
  * literal values runs that statement's plan with its literals bound instead of being parsed and
  * typed again. A shape is cached only when binding is exact: the plan of the statement with every
  * literal changed equals the cached plan with those literals bound
  */
class StatementPlanCache(maxEntries: Int = 1024):
  import StatementPlanCache.*

  private val entries =
    new java.util.LinkedHashMap[String, Entry](16, 0.75f, true):
      override def removeEldestEntry(e: java.util.Map.Entry[String, Entry]): Boolean =
        this.size() > maxEntries

  /**
    * The entry of the shape. A cached plan is returned only when its slots are where `shape` has
    * them
    */
  def get(shape: StatementShape): Option[Entry] = synchronized(Option(entries.get(shape.key)))
    .filter {
      case c: Cached =>
        c.slots.map(s => (s.token, s.offset, s.length)) ==
          shape.slots.map(s => (s.token, s.offset, s.length))
      case Uncacheable =>
        true
    }

  def put(shape: StatementShape, e: Entry): Unit = synchronized(entries.put(shape.key, e))

  def clear(): Unit = synchronized(entries.clear())

  def size: Int = synchronized(entries.size())

end StatementPlanCache

object StatementPlanCache:
  sealed trait Entry

  /** A shape whose plans depend on its literal values in other ways than its literals */
  case object Uncacheable extends Entry

  /**
    * The plan of a statement of the shape, with the root context it was compiled in and the
    * source-folder units it may depend on
    */
  case class Cached(
      plan: LogicalPlan,
      slots: IndexedSeq[StatementSlot],
      context: Context,
      // Source-folder units with their modification times when the plan was compiled
      sources: List[(CompilationUnit, Long)]
  ) extends Entry

  /**
    * `plan` with the literal of each slot of `from` replaced by the one of `to`, the same slot of a
    * statement of the same shape. None when a literal of `to` is of another kind (an integer past
    * 64 bits) or a slot has no literal in the plan
    */
  def bind(
      plan: LogicalPlan,
      from: IndexedSeq[StatementSlot],
      to: IndexedSeq[StatementSlot]
  ): Option[LogicalPlan] =
    if from.size != to.size then
      None
    else
      val bySpan  = from.zip(to).map((f, t) => f.literalStart -> (f, t)).toMap
      val bound   = scala.collection.mutable.Set.empty[Int]
      var failed  = false
      val newPlan = plan.transformUpExpressions {
        case l: Literal if bySpan.get(l.span.start).exists(_._1.sameKind(l)) =>
          val (_, t) = bySpan(l.span.start)
          t.literal(l.span).filter(t.sameKind) match
            case Some(n) =>
              n.copyMetadataFrom(l)
              bound += l.span.start
              n
            case None =>
              failed = true
              l
      }
      Option.when(!failed && bound.size == bySpan.size)(newPlan)

end StatementPlanCache
