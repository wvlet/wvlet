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

import wvlet.lang.access.Grantee
import wvlet.lang.access.Privilege
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException

/** The words of `grant`, `revoke`, and `show grants`, shared by the Wvlet and SQL parsers */
object PrivilegeSyntax:
  /** Object kinds after `on`; `database` is read as `catalog` */
  val objectKinds: Set[String] = Set(
    "catalog",
    "database",
    "schema",
    "table",
    "connection",
    "org",
    "project",
    "machine",
    "location"
  )

  val granteeKinds: Set[String] = Set("user", "group", "org")

  def isObjectKind(word: String): Boolean = objectKinds.contains(word.toLowerCase)

  def isGranteeKind(word: String): Boolean = granteeKinds.contains(word.toLowerCase)

  def objectKind(word: String): String =
    word.toLowerCase match
      case "database" =>
        "catalog"
      case other =>
        other

  def privilege(word: String, loc: SourceLocation): Privilege =
    try
      Privilege.parse(word)
    catch
      case e: WvletLangException =>
        throw StatusCode.SYNTAX_ERROR.newException(e.getMessage, loc)

  def grantee(kind: String, name: String): Grantee =
    kind.toLowerCase match
      case "group" =>
        Grantee.Group(name)
      case "org" =>
        Grantee.Org(name)
      case _ =>
        Grantee.User(name)

end PrivilegeSyntax
