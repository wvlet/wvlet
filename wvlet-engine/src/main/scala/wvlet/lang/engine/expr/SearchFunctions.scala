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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.search.SearchMarker
import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.engine.vector.PType

/**
  * The full-text search functions of a text. A call reads only its arguments, and a query is parsed
  * once while the rows have the same one
  */
private[expr] object SearchFunctions:
  /** `highlight(text, query, open, close, tokenizer)` */
  def bindHighlight(args: Seq[VExpr]): VExpr = RowFn(
    "highlight",
    args.map(ScalarFunctions.stringArg("highlight", _)),
    PType.Str,
    a => markerOf(text(a, 1), text(a, 4)).highlight(text(a, 0), text(a, 2), text(a, 3))
  )

  /** `snippet(text, query, words, open, close, tokenizer)` */
  def bindSnippet(args: Seq[VExpr]): VExpr = RowFn(
    "snippet",
    args
      .zipWithIndex
      .map {
        case (size, 2) =>
          ScalarFunctions.toLong(size)
        case (e, _) =>
          ScalarFunctions.stringArg("snippet", e)
      },
    PType.Str,
    a =>
      val size = a(2).asInstanceOf[Long]
      if size < 1 then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"snippet needs a positive number of words: ${size}")
      markerOf(text(a, 1), text(a, 5)).snippet(
        text(a, 0),
        size.min(Int.MaxValue).toInt,
        text(a, 3),
        text(a, 4)
      )
  )

  private def text(a: Array[Any], i: Int): String = a(i).asInstanceOf[String]

  private case class Last(query: String, tokenizer: String, marker: SearchMarker)

  // A marker is for one thread
  private val last = new ThreadLocal[Last]

  private def markerOf(query: String, tokenizer: String): SearchMarker =
    val l = last.get()
    if l != null && l.query == query && l.tokenizer == tokenizer then
      l.marker
    else
      val marker = SearchMarker(query, TextAnalyzer.of(tokenizer))
      last.set(Last(query, tokenizer, marker))
      marker

end SearchFunctions
