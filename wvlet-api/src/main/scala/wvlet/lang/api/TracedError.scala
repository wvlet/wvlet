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
package wvlet.lang.api

/**
  * A node that an error passed through, by what doesn't change when its definition is inlined
  *
  * @param span
  *   the offsets in the file of the definition, which the span doesn't tell
  * @param name
  *   the node's own name (e.g., of a function or a column), or empty
  */
case class ErrorNode(span: Span, kind: String, name: String)

/**
  * An error that records the nodes it passed through, innermost first, to find its place in the
  * source files later. The record is on the error, since the planner saves errors and rethrows them
  */
trait TracedError extends Throwable:
  private var nodes: List[ErrorNode] = Nil

  /** The nodes, innermost first */
  def errorNodes: List[ErrorNode] = nodes.reverse

  def addErrorNode(node: ErrorNode): Unit =
    // A node can be recorded again, as its binders call each other
    if !nodes.headOption.contains(node) then
      nodes = node :: nodes

  /** Forget the nodes recorded so far, e.g., those of raw SQL text, which are in no file */
  def clearErrorNodes(): Unit = nodes = Nil

object TracedError:
  // Carries the node of an error that isn't a TracedError, e.g., one of reading a file
  private class Trace(val node: ErrorNode)
      extends Exception("reading a file of the query", null, false, false)

  /** The error to throw in place of `e`, of any type, with a node attached */
  def attach(e: Throwable, node: ErrorNode): Throwable =
    e match
      case t: TracedError =>
        t.addErrorNode(node)
        e
      case _ =>
        val kept =
          if e.getClass.getName == "scala.scalajs.js.JavaScriptException" then
            // A JavaScript error (e.g., of Node's fs) is wrapped anew at each catch
            java.io.IOException(e.getMessage, e)
          else
            e
        kept.addSuppressed(Trace(node))
        kept

  private def recordedIn(e: Throwable): List[ErrorNode] =
    e match
      case t: TracedError =>
        t.errorNodes
      case _ =>
        e.getSuppressed
          .iterator
          .collect { case t: Trace =>
            t.node
          }
          .toList

  /** The nodes of the first error in the chain of causes that has any */
  def nodesOf(e: Throwable): List[ErrorNode] = Iterator
    .iterate(e)(_.getCause)
    .take(10)
    .takeWhile(_ != null)
    .map(recordedIn)
    .find(_.nonEmpty)
    .getOrElse(Nil)

end TracedError
