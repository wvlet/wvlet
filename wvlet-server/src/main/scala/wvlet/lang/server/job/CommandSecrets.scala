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
package wvlet.lang.server.job

import scala.util.matching.Regex

/**
  * Recognizes secrets in a command line, which the job history would keep for everyone who may see
  * the job. The patterns are those of `redact` in `scripts/monitor/sampler.py`, narrowed where a
  * wrong match would only refuse a harmless command: a name has to end with the word, so
  * `--author=x` and `--token-file=x` pass.
  */
object CommandSecrets:
  // Not PWD and OLDPWD, which hold a folder
  private val Name =
    "(?!(?:old)?pwd\\b)[\\w.-]*(?:token|secret|password|passwd|passphrase|pwd|credentials?|" +
      "api[-_]?key|access[-_]?key|private[-_]?key|secret[-_]?key|(?<![a-z])(?:auth|pass))\\d*"

  // A variable or a command that is read on the machine is the way to pass a secret
  private val Value = "['\"]?(?![$`'\"\\s]|\\*\\*\\*)[^\\s'\"&;|)]"

  private val patterns: Seq[Regex] = Seq(
    s"(?i)(?<![\\w.-])${Name}['\"]?\\s*[=:]\\s*${Value}",
    s"(?i)(?<!\\S)['\"]?--?${Name}\\s+(?!-)${Value}",
    s"(?i)authorization['\"]?\\s*[=:]\\s*['\"]?(?:(?:bearer|basic)\\s+)?${Value}",
    s"(?i)\\b(?:sshpass|mysql\\w*|mariadb\\w*|login)\\b[^|;&\\n]*?\\s-p\\s*${Value}",
    s"(?<!\\S)(?:-u|--user|--proxy-user)[\\s=]*['\"]?(?!\\d+:\\d+(?!\\S))[^\\s:'\"/$$]+:${Value}",
    "(?i)\\b(?:bearer|basic)\\s+(?!\\$)[\\w.~+/=-]{16,}",
    "://[^/\\s@:$]+:(?!\\$)[^/\\s@]+@",
    "\\b(?:gh[a-z]_|github_pat_|sk-|xox[a-z]-|glpat-|AKIA|AIza|eyJ)[\\w.-]{16,}",
    // A long word that mixes cases and digits, unlike a path, a branch, or a commit
    "(?<![\\w/.+=-])(?=[\\w+=-]*\\d)(?=[\\w+=-]*[a-z])(?=[\\w+=-]*[A-Z])[\\w+-]{32,}={0,2}(?![\\w/.])",
    "-----BEGIN [A-Z ]*PRIVATE KEY-----"
  ).map(_.r)

  /** Whether `text` seems to hold a secret */
  def isIn(text: String): Boolean = patterns.exists(_.findFirstIn(text).isDefined)

  /** Whether the name or a label of a task seems to hold a secret, or a label is called like one */
  def isInLabels(name: Option[String], labels: Map[String, String]): Boolean =
    name.exists(isIn) || labels.exists((k, v) => isIn(v) || isIn(s"${k}=${v}"))
