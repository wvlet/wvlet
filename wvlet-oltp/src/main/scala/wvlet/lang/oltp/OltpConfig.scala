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

/**
  * Settings of an [[OltpStore]].
  *
  * @param memtableBytes
  *   the memtable size at which it is frozen and flushed into a sorted run
  * @param maxRuns
  *   the number of sorted runs above which they are compacted into one
  * @param maxGroupSize
  *   the most transactions the sequencer puts in one log append
  */
case class OltpConfig(memtableBytes: Long = 64L << 20, maxRuns: Int = 8, maxGroupSize: Int = 1024):
  def withMemtableBytes(n: Long): OltpConfig = copy(memtableBytes = n)
  def withMaxRuns(n: Int): OltpConfig        = copy(maxRuns = n)
  def withMaxGroupSize(n: Int): OltpConfig   = copy(maxGroupSize = n)
