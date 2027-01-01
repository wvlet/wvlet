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

import java.util.regex.Pattern
import scala.scalajs.js

/** Scala.js has no java.text.Normalizer: use JavaScript's String.prototype.normalize */
trait TextCompatImpl extends TextCompat:
  def rootUpperCase(s: String): String = s.toUpperCase
  def rootLowerCase(s: String): String = s.toLowerCase

  def nfcNormalize(s: String): String = s
    .asInstanceOf[js.Dynamic]
    .normalize("NFC")
    .asInstanceOf[String]

  // caseInsensitive is never set, as the letters are written out
  def compileRegex(p: String, caseInsensitive: Boolean, dotAll: Boolean): Pattern =
    val dot =
      if dotAll then
        Pattern.DOTALL
      else
        0
    Pattern.compile(p, Pattern.UNIX_LINES | dot)

  def regexLookaround: Boolean = true

  // The flags fold ASCII only, are rejected within a pattern, and don't go with \b
  def regexCaseFolding: CaseFolding = CaseFolding.Expanded
