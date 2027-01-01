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

import wvlet.lang.lstore.CommitResult
import wvlet.uni.test.UniTest

trait CommitResults:
  this: UniTest =>

  /** The version of a commit that must have succeeded */
  protected def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  /** The reason of a conflict that must have been found */
  protected def conflict(r: CommitResult): String =
    r match
      case CommitResult.Conflict(reason) =>
        reason
      case other =>
        fail(s"Expected a conflict: ${other}")
