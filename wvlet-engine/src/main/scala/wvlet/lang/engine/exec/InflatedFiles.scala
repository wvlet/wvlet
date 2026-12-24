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
package wvlet.lang.engine.exec

/** The text of gzipped files, inflated to files of this process that its queries share */
private[engine] trait InflatedFiles:
  /**
    * `body` with the path of a file that holds the inflated text of the file at `path`. The file is
    * inflated unless it was, not long ago, with the same `key`, inside `checked`, which may fail
    */
  def reading[A](path: String, key: Any, checked: (=> Unit) => Unit)(body: String => A): A
