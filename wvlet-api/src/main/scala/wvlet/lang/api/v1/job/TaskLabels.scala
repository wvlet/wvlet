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
package wvlet.lang.api.v1.job

/**
  * The rules for the name and the labels of a task. They are for people: what they say has no
  * effect on where or when a task runs, or on who may see it
  */
object TaskLabels:
  val MaxNameLength: Int  = 100
  val MaxLabels: Int      = 16
  val MaxKeyLength: Int   = 40
  val MaxValueLength: Int = 200

  /** The key under which the job history keeps a task's name beside its labels */
  val NameKey: String = "name"

  private val Key = "[a-z][a-z0-9_.-]*".r

  // Text that would break the line it is shown on, or show in another order than it is stored
  private def isUnprintable(c: Char): Boolean =
    c.isControl ||
      (c >= '\u2028' && c <= '\u202e') ||
      (c >= '\u2066' && c <= '\u2069') || c == '\u200e' || c == '\u200f'

  private def problemOf(what: String, text: String, maxLength: Int): Option[String] =
    if text.isBlank then
      Some(s"${what} is empty")
    else if text.length > maxLength then
      Some(s"${what} may have ${maxLength} characters at most")
    else if text.exists(isUnprintable) then
      Some(s"${what} may not have line breaks or control characters")
    else
      None

  private def problemOfKey(key: String): Option[String] =
    if key == NameKey then
      Some(s"'${NameKey}' is not a label, but the task's own name")
    else if key.length > MaxKeyLength || !Key.matches(key) then
      Some(
        s"The key of a label is a lower-case letter, then lower-case letters, digits, '_', '.', " +
          s"or '-', and has ${MaxKeyLength} characters at most"
      )
    else
      None

  /** Why a task can't have this name and these labels, if so. Doesn't quote them */
  def problem(name: Option[String], labels: Map[String, String]): Option[String] =
    if labels.size > MaxLabels then
      Some(s"A task may have ${MaxLabels} labels at most")
    else
      name
        .flatMap(problemOf("The name of the task", _, MaxNameLength))
        .orElse(labels.keys.flatMap(problemOfKey).headOption)
        .orElse(
          labels
            .flatMap((k, v) => problemOf(s"The value of label ${k}", v, MaxValueLength))
            .headOption
        )

  /** `text` as a name or a value of at most `maxLength` characters, if anything is left of it */
  def clean(text: String, maxLength: Int): Option[String] =
    val line =
      text
        .map(c =>
          if isUnprintable(c) then
            ' '
          else
            c
        )
        .trim
    val cut =
      if line.length > maxLength then
        // Not between the two halves of a character
        val head = line.take(maxLength - 1)
        s"${
            if head.last.isHighSurrogate then
              head.init
            else
              head
          }…"
      else
        line
    Option.when(cut.nonEmpty)(cut)

  /** The key and value of `key=value`, if `text` is one */
  def parse(text: String): Option[(String, String)] =
    text.indexOf('=') match
      case i if i > 0 && i < text.length - 1 =>
        Some(text.substring(0, i).trim -> text.substring(i + 1).trim)
      case _ =>
        None

end TaskLabels
