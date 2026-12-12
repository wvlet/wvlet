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
package wvlet.lang.ui.server

import wvlet.lang.ui.component.monaco.MonacoEditor
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar

import scala.collection.mutable
import scala.scalajs.js
import scala.util.Try

/**
  * Query text colored like the editors: Wvlet or SQL split by the editors' own tokenizer, so Pulse,
  * Agents, and the query list read the same as the code being written
  */
object Highlight:
  // Token runs of each line: text and CSS class ("" for plain)
  private type Lines = Seq[Seq[(String, String)]]

  // Views re-render once a second, so tokenized texts are kept; the oldest go first
  private val cache    = mutable.LinkedHashMap.empty[(String, String), Lines]
  private val MaxCache = 1000

  private def category(tpe: String): String =
    tpe.takeWhile(_ != '.') match
      case "keyword" =>
        "keyword"
      case "string" =>
        "string"
      case "number" =>
        "number"
      case "comment" =>
        "comment"
      case "operator" | "delimiter" =>
        "operator"
      case "type" | "predefined" =>
        "type"
      case "function" =>
        "function"
      case _ =>
        ""

  private def tokenize(text: String, lang: String): Lines =
    val lines = text.split("\n", -1).toSeq
    Try(MonacoEditor.tokenize(text, lang)).toOption match
      case None =>
        lines.map(l => Seq(l -> ""))
      case Some(tokens) =>
        lines
          .zipWithIndex
          .map { (line, i) =>
            val ts = tokens.lift(i).map(_.toSeq).getOrElse(Seq.empty)
            ts.zipWithIndex
              .map { (t, j) =>
                val start = t.offset.asInstanceOf[Int]
                val end   = ts.lift(j + 1).map(_.offset.asInstanceOf[Int]).getOrElse(line.length)
                line.substring(start min line.length, end min line.length) ->
                  category(t.`type`.asInstanceOf[String])
              }
              .filter(_._1.nonEmpty) match
              case Seq() =>
                Seq(line -> "")
              case runs =>
                runs
          }

  private def linesOf(text: String, lang: String): Lines =
    cache.get((lang, text)) match
      case Some(l) =>
        l
      case None =>
        val l = tokenize(text, lang)
        // Keep only colored results: before the tokenizer loads, every run is plain
        if l.exists(_.exists(_._2.nonEmpty)) then
          if cache.size >= MaxCache then
            cache.remove(cache.head._1)
          cache((lang, text)) = l
        l

  // Monaco loads tokenizers lazily: text shown before then is re-colored once they load
  private val ready: RxVar[Boolean] = Rx.variable(false)

  /** Load the tokenizers now, so the first views show colored text as soon as possible */
  def warmUp(): Unit =
    var tries         = 0
    def probe(): Unit =
      tries += 1
      if tokenize("from t", "wvlet").exists(_.exists(_._2.nonEmpty)) then
        ready := true
      else if tries < 100 then
        js.timers.setTimeout(100)(probe())
    probe()

  /** `text` as colored spans, one line after another */
  def apply(text: String, lang: String = "wvlet"): RxElement =
    if ready.get then
      spans(text, lang)
    else
      span(ready.map(_ => spans(text, lang)))

  private def spans(text: String, lang: String): RxElement = span(
    cls -> "wv-hl",
    linesOf(text, lang)
      .zipWithIndex
      .map { (runs, i) =>
        span(
          if i > 0 then
            "\n"
          else
            ""
          ,
          runs.map { (t, c) =>
            if c.isEmpty then
              span(t)
            else
              span(cls -> s"wv-tok--${c}", t)
          }
        )
      }
  )

end Highlight
