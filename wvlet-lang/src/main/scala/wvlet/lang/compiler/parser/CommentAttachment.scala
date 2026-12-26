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
package wvlet.lang.compiler.parser

import wvlet.lang.api.Span
import wvlet.lang.compiler.SourceFile
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.expr.UnquotedIdentifier

/**
  * Attaches the comments of a text to the syntax tree nodes (LogicalPlan or Expression) parsed from
  * it:
  *
  *   - A comment that follows a node on the same line becomes a post comment of the node
  *   - Another one becomes a comment of the node that follows it
  *   - Those left at the end become post comments of the outermost node
  *
  * Of the nodes with the same start, only the innermost one gets comments.
  */
object CommentAttachment:

  /** Attach the comments to the nodes of the given tree, in time linear to the text's length */
  def attach[Token](root: SyntaxTreeNode, comments: List[TokenData[Token]])(using
      src: SourceFile
  ): Unit =
    if comments.nonEmpty then
      val nodes = NodesByStart(src.length + 1)
      nodes.add(root)
      if nodes.outermost != null then
        attachTo(nodes, comments.sortBy(_.span.end))

  private def attachTo[Token](nodes: NodesByStart, sortedComments: List[TokenData[Token]])(using
      src: SourceFile
  ): Unit =
    var rest  = sortedComments
    var start = nodes.firstStart
    while rest.nonEmpty && start <= nodes.lastStart do
      // The nodes from here to the next comment that gets a node, all compared with the same one
      val c         = rest.head
      val cStart    = c.span.start
      val cEnd      = c.span.end
      val lineStart = src.startOfLine(cEnd)
      var found     = false
      while !found && start <= nodes.lastStart do
        val end = nodes.innermostEnd(start)
        if end >= 0 then
          // The last node takes no preceding comments: they are the package's
          if cEnd <= start && start < nodes.lastStart then
            nodes.innermost(start).withComment(c)
            found = true
          else if end <= cStart && end >= lineStart then
            nodes.innermost(start).withPostComment(c)
            found = true
        if !found then
          start += 1
      if found then
        rest = rest.tail
    rest.foreach(nodes.outermost.withPostComment(_))

  /** The innermost node at each start offset. Of nodes with the same span, the last in pre-order */
  private class NodesByStart(initialSize: Int):
    private var nodes = new Array[SyntaxTreeNode](initialSize)
    // The ends of the nodes plus one, so that 0 is no node. Reading them is faster than the nodes
    private var ends = new Array[Int](initialSize)

    var outermost: SyntaxTreeNode = null
    var firstStart: Int           = Int.MaxValue
    private var outermostEnd: Int = -1
    var lastStart: Int            = -1

    def innermost(start: Int): SyntaxTreeNode = nodes(start)

    /** The end of the innermost node at the offset, or -1 */
    def innermostEnd(start: Int): Int = ends(start) - 1

    /** Add the nodes in the given value: a node, or a field of a node */
    def add(x: Any): Unit =
      x match
        // Most fields of leaves. Tests for a class are cheaper than those for a trait
        case _: String | _: Span | _: java.lang.Boolean =>
        case n: UnquotedIdentifier                      =>
          // The most frequent node, without nodes in it
          addNode(n, n.span)
        case n: SyntaxTreeNode =>
          addNode(n, n.span)
          var i     = 0
          val arity = n.productArity
          while i < arity do
            add(n.productElement(i))
            i += 1
        case o: Option[?] =>
          if o.isDefined then
            add(o.get)
        case xs: List[?] =>
          var rest = xs
          while rest.nonEmpty do
            add(rest.head)
            rest = rest.tail
        case xs: Seq[?] =>
          xs.foreach(add)
        case i: Iterator[?] =>
          i.foreach(add)
        case _ =>

    private def addNode(n: SyntaxTreeNode, span: Span): Unit =
      if span.nonEmpty then
        val start = span.start
        val end   = span.end
        if start >= nodes.length then
          // The offsets of a node in a sql"..." text are not those of the source
          val size = math.max(start + 1, nodes.length * 2)
          nodes = java.util.Arrays.copyOf(nodes, size)
          ends = java.util.Arrays.copyOf(ends, size)
        val current = ends(start)
        if current == 0 || end < current then
          nodes(start) = n
          ends(start) = end + 1
        if start < firstStart || (start == firstStart && end > outermostEnd) then
          outermost = n
          firstStart = start
          outermostEnd = end
        if start > lastStart then
          lastStart = start

  end NodesByStart

end CommentAttachment
