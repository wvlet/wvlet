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
package wvlet.lang.compiler.codegen

/**
  * Comments that Wvlet adds to generated SQL. Those of a query's author never go into it: engines
  * disagree on where a block comment ends, so its text could become SQL
  */
private[lang] object SqlComment:

  /** `text` as a comment to the end of the line, which no line break in the text can end */
  def line(text: String): String =
    val safe = text.map { c =>
      if c.isControl || c == '\u2028' || c == '\u2029' then
        ' '
      else
        c
    }
    s"-- ${safe}"
