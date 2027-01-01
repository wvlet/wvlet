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
package wvlet.lang.engine.catalog

import wvlet.lang.engine.vector.*

/**
  * A table whose batches are its parts, so that a scan runs as morsels, or a table that can't be
  * split when `split` is false or there is one batch
  */
class PartsTable(val name: String, val schema: Schema, batches: Seq[Batch], split: Boolean = true)
    extends TableSource:
  def scan(spec: ScanSpec): Iterator[Batch]                   = batches.iterator
  override def canSplit: Boolean                              = true
  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    if split && batches.size > 1 then
      Some(ScanSplits(batches.toIndexedSeq.map(b => () => Iterator.single(b)), () => ()))
    else
      None
