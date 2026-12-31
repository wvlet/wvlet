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
package wvlet.lang.oltp

/** Keys from `from` (inclusive) to `until` (exclusive; None for no upper bound) */
case class KeyRange(from: Bytes, until: Option[Bytes]):
  def contains(key: Bytes): Boolean = key >= from && until.forall(key < _)

/**
  * What a transaction asks to commit: its isolation level, the version it read at, what it read
  * (keys and ranges), and its writes, or the `files` that hold them
  */
case class CommitRequest(
    iso: Isolation,
    readVersion: Long,
    pointReads: IndexedSeq[Bytes],
    rangeReads: IndexedSeq[KeyRange],
    writes: IndexedSeq[Write],
    files: Option[FileRun] = None
)

/**
  * The commit-time conflict check. The sequencer calls it once per request, in commit order, with
  * the version the request gets if accepted; an implementation remembers what it accepted.
  */
trait CommitCheck:
  /** None to accept `req` at `version`, or the reason to reject it */
  def check(req: CommitRequest, version: Long): Option[String]

  /**
    * Lets go of the files of large transactions up to `version`. It may reject read versions before
    * that from now on
    */
  def forgetFiles(version: Long): Unit = ()

object CommitCheck:
  /** Accepts every request, so concurrent writers of a key get last-writer-wins */
  val acceptAll: CommitCheck = (_, _) => None
