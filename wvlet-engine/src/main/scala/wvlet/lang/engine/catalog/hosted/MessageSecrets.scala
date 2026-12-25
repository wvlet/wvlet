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
package wvlet.lang.engine.catalog.hosted

/** Hides credentials that a service quotes in its error messages */
private[hosted] object MessageSecrets:
  private val Hidden = "***"

  // What follows an authorization scheme, whoever issued it
  private val Authorization = "(?i)\\b(bearer|basic)\\s+[^\\s\"',;]+".r

  // A message may be cut in the middle of a secret, so its first characters are enough to hide it
  private val PrefixLength = 8

  def hide(message: String, secrets: Seq[String]): String =
    val schemes = Authorization.replaceAllIn(message, m => s"${m.group(1)} ${Hidden}")
    secrets
      .filter(_.nonEmpty)
      .foldLeft(schemes) { (text, secret) =>
        val whole = text.replace(secret, Hidden)
        if secret.length <= PrefixLength then
          whole
        else
          val at = whole.indexOf(secret.take(PrefixLength))
          if at < 0 then
            whole
          else
            // Everything after a cut secret may be a part of it
            s"${whole.take(at)}${Hidden}"
      }
