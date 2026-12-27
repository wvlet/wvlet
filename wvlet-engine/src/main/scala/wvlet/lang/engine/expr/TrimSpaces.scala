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

/** The trims without an argument for characters. Casts and parsers have rules of their own */
private[expr] object TrimSpaces:
  /**
    * Whether DuckDB's trims remove the character: the space separators of Unicode (Zs), without
    * tabs, newlines, and other controls. Listed, as the platforms' Unicode data differs
    */
  private[expr] val isSpace: Int => Boolean =
    c =>
      if c < 0x80 then
        c == ' '
      else
        c == 0xa0 || c == 0x1680 ||
        (c >= 0x2000 && c <= 0x200a) || c == 0x202f || c == 0x205f || c == 0x3000

  def trim(s: String): String  = OptionalArguments.trim(s, true, true)(isSpace)
  def ltrim(s: String): String = OptionalArguments.trim(s, true, false)(isSpace)
  def rtrim(s: String): String = OptionalArguments.trim(s, false, true)(isSpace)

end TrimSpaces
