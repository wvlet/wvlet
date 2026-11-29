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
import java.util.regex.PatternSyntaxException
import scala.scalajs.js

/** Scala.js has no java.text.Normalizer: use JavaScript's String.prototype.normalize */
trait TextCompatImpl extends TextCompat:
  def nfcNormalize(s: String): String = s
    .asInstanceOf[js.Dynamic]
    .normalize("NFC")
    .asInstanceOf[String]

  def compileRegex(p: String, caseInsensitive: Boolean, dotAll: Boolean): Pattern =
    val flags =
      Pattern.UNIX_LINES | (
        if dotAll then
          Pattern.DOTALL
        else
          0
      )
    if !caseInsensitive then
      Pattern.compile(p, flags)
    else
      try
        Pattern.compile(p, flags | Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE)
      catch
        // Unicode folding with \b needs ECMAScript 2018. An ASCII pattern can fold ASCII instead,
        // which differs only for the letters outside ASCII that fold to ASCII (the Kelvin sign)
        case _: PatternSyntaxException if p.forall(_ < 128) =>
          Pattern.compile(p, flags | Pattern.CASE_INSENSITIVE)

  def regexLookaround: Boolean = true
