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
package wvlet.lang.model

import wvlet.lang.api.LinePosition
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.ContextUtil.*
import wvlet.lang.compiler.parser.TokenData
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.Type.NoType
import wvlet.uni.log.LogSupport

/**
  * A base class for LogicalPlan and Expression
  */
trait TreeNode extends TreeNodeCompat

trait SyntaxTreeNode extends TreeNode with Product with LogSupport:
  private var _symbol: Symbol                  = Symbol.NoSymbol
  private var _tpe: Type                       = NoType
  private var _comment: List[TokenData[?]]     = Nil
  private var _postComment: List[TokenData[?]] = Nil

  private var _inSqlText: Boolean = false

  /**
    * Whether the node was parsed from a `sql"..."` text, whose offsets are in the text and not in a
    * source file
    */
  def isInSqlText: Boolean = _inSqlText

  /** Mark this node and the nodes under it as parsed from a `sql"..."` text */
  def markInSqlText(): this.type =
    collectAllNodes.foreach(_._inSqlText = true)
    this

  /** Mark this node alone, as one that replaces a node of a `sql"..."` text */
  def withSqlTextMarkOf(n: SyntaxTreeNode): this.type =
    _inSqlText ||= n._inSqlText
    this

  def linePosition(using ctx: Context): LinePosition = ctx.sourceLocationAt(span).position

  def endLinePosition(using ctx: Context): LinePosition =
    ctx.compilationUnit.sourceFile.sourceLocationAt(span.end).position

  def childNodes: List[SyntaxTreeNode] =
    val l                  = List.newBuilder[SyntaxTreeNode]
    def loop(x: Any): Unit =
      x match
        case n: SyntaxTreeNode =>
          l += n
        case xs: Seq[?] =>
          xs.foreach(loop)
        case o: Option[?] =>
          o.foreach(loop)
        case i: Iterator[?] =>
          i.foreach(loop)
        case _ =>
    loop(this.productIterator)
    l.result()

  /**
    * Calls `f` on this node and all nodes under it, each before the ones under it. It keeps the way
    * back in a list instead of the stack: Scala Native ends the process when a recursion through
    * function values or overridden methods runs out of stack
    */
  def foreachNode(f: SyntaxTreeNode => Unit): Unit =
    var rest: List[List[SyntaxTreeNode]] = List(List(this))
    while rest.nonEmpty do
      rest.head match
        case n :: siblings =>
          rest = siblings :: rest.tail
          f(n)
          rest = n.childNodes :: rest
        case Nil =>
          rest = rest.tail

  def collectAllNodes: List[SyntaxTreeNode] =
    val lst = List.newBuilder[SyntaxTreeNode]
    foreachNode(lst += _)
    lst.result()

  /**
    * Copy the symbol, type, and comments of the given node into this node. This is the metadata
    * half of replacing a node in the plan: when the source node is its symbol's definition tree,
    * the definition link follows the replacement, so symbol.tree always points to the latest
    * version of a rewritten definition. Copying a node that merely references the symbol (e.g. an
    * identifier carrying the symbol of its definition) does not re-point the definition
    */
  def copyMetadataFrom(t: SyntaxTreeNode): Unit =
    // Copy symbol, type, and comments
    _symbol = t._symbol
    _tpe = t._tpe
    _comment = t._comment
    _postComment = t._postComment
    _inSqlText ||= t._inSqlText
    if (_symbol ne Symbol.NoSymbol) && (_symbol.tree eq t) then
      _symbol.tree = this

  def symbol: Symbol            = _symbol
  def symbol_=(s: Symbol): Unit = _symbol = s

  // Type accessors
  def tpe: Type            = _tpe
  def tpe_=(t: Type): Unit = _tpe = t

  // Helper to check if node is typed
  def isTyped: Boolean = _tpe != NoType

  def comments: List[TokenData[?]]     = _comment
  def postComments: List[TokenData[?]] = _postComment

  def withComment(d: TokenData[?]): this.type =
    _comment = d :: _comment
    this

  def withPostComment(d: TokenData[?]): this.type =
    _postComment = d :: _postComment
    this

  /** A copy with `newArgs`, or this node when they differ only in values for its names */
  protected def copyInstance(newArgs: Seq[AnyRef]): this.type =
    val args = NameSlots.restore(this, newArgs)
    if (args ne newArgs) && args.corresponds(productIterator.toSeq)(isSameArg) then
      this
    else
      newInstanceOf(args)

  private def isSameArg(a: Any, b: Any): Boolean =
    (a, b) match
      case (x: Seq[?], y: Seq[?]) =>
        x.corresponds(y)(isSameArg)
      case (Some(x), Some(y)) =>
        isSameArg(x, y)
      case (x: SyntaxTreeNode, y: SyntaxTreeNode) =>
        x eq y
      case _ =>
        a == b

  private def newInstanceOf(newArgs: Seq[AnyRef]): this.type =
    // Using non-JVM reflection to support Scala.js/Scala Native
    try
      val args = newArgs.map { (x: Any) =>
        x match
          case s: Span =>
            // Span can be a plain Long type due to Scala's internal optimization
            s.coordinate
          case other =>
            other
      }
      val newObj = getSingletonObject.getOrElse(newInstance(args*))
      newObj match
        case t: SyntaxTreeNode =>
          // Copy metadata to preserve symbol and comments, following the definition link when
          // this node is the symbol's defining tree
          t.copyMetadataFrom(this)
        case _ =>
      newObj.asInstanceOf[this.type]
    catch
      case e: IllegalArgumentException =>
        val details =
          e.getCause match
            case ce: ClassCastException =>
              s"${e.getMessage}: ${ce.getMessage}"
            case _ =>
              e.getMessage

        throw StatusCode
          .INTERNAL_ERROR
          .newException(
            s"Failed to create ${nodeName} node: ${details}\n[args]${newArgs.mkString(
                "\n - ",
                "\n - ",
                ""
              )}",
            e
          )

  /**
    * @return
    *   the code location in the SQL text if available
    */
  def span: Span
  def sourceLocation(using ctx: Context): SourceLocation = ctx.sourceLocationAt(span)

  def sourceLocationOfCompilationUnit(using cu: CompilationUnit): SourceLocation = cu
    .sourceLocationAt(span)

  def locationString(using ctx: Context): String = sourceLocation(using ctx).locationString

  def nodeName: String =
    val n = this.getClass.getSimpleName
    n.stripSuffix("$")

end SyntaxTreeNode
