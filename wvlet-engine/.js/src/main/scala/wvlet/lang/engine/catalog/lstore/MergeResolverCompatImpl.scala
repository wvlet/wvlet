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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode

/** Scala.js starts no processes, so it runs no merge resolver */
trait MergeResolverCompatImpl extends MergeResolverCompat:
  def runCommand(command: String, input: Seq[String], timeoutMillis: Long): Seq[String] =
    throw StatusCode
      .NOT_IMPLEMENTED
      .newException("A merge resolver can't run here: this platform starts no process")
