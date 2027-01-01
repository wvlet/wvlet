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
package wvlet.lang.access

object TestGrants:
  /** The grant of a text such as `read on schema sales.raw to user alice` */
  def grantOf(s: String): Grant =
    val (priv, rest)  = s.span(_ != ' ')
    val Array(on, to) = rest.trim.stripPrefix("on ").split(" to ")
    Grant(Privilege.parse(priv), SecurableObject.parse(on), Grantee.parse(to))
