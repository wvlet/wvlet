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
package wvlet.lang.ui.playground

import scala.scalajs.js
import scala.util.Try

/** The hash of a playground URL, such as `example=...` or `wvlet=...` */
object NotebookLink:
  /** The parameters by name, the first of each. None when the link is damaged */
  def parse(hash: String): Option[Map[String, String]] =
    Try {
      hash
        .split('&')
        .map { kv =>
          val (name, value) = kv.span(_ != '=')
          name -> js.URIUtils.decodeURIComponent(value.drop(1))
        }
        .reverse
        .toMap
    }.toOption
