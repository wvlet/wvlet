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

trait TextCompatImpl extends TextCompat:
  // Java maps some letters by their neighbors or to several letters. The latter make the text longer
  // (`ß` to `SS`), and of the former only a sigma at the end of a word doesn't
  def platformCase(s: String, upper: Boolean): String =
    if !upper && s.indexOf('Σ') >= 0 then
      null
    else
      val mapped =
        if upper then
          s.toUpperCase(java.util.Locale.ROOT)
        else
          s.toLowerCase(java.util.Locale.ROOT)
      if mapped.length == s.length then
        mapped
      else
        null

  def nfcNormalize(s: String): String = java
    .text
    .Normalizer
    .normalize(s, java.text.Normalizer.Form.NFC)

  // UNICODE_CASE always, as the pattern may turn case folding on by its flags
  def compileRegex(p: String, caseInsensitive: Boolean, dotAll: Boolean): Pattern =
    val dot =
      if dotAll then
        Pattern.DOTALL
      else
        0
    val fold =
      if caseInsensitive then
        Pattern.CASE_INSENSITIVE
      else
        0
    Pattern.compile(p, Pattern.UNIX_LINES | Pattern.UNICODE_CASE | dot | fold)

  def regexLookaround: Boolean = true

  def regexCaseFolding: CaseFolding = CaseFolding.Corrected

end TextCompatImpl
