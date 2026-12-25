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
  * @param maxFrozenMemtables
  *   the number of frozen memtables above which commits wait for a flush
  * @param mergeWidth
  *   the number of neighbouring sorted runs of similar size that are merged into one
  * @param maxGroupSize
  *   the most transactions the sequencer puts in one log append
  * @param isolation
  *   the isolation level of transactions that don't choose one
  * @param resolvers
  *   the number of key-range resolvers, splitting the first key byte evenly
  * @param resolverWindow
  *   the number of recent versions the resolvers keep writes for; a transaction reading at an older
  *   version is rejected
  * @param resolverBytes
  *   the memory for the resolvers' recent writes. A transaction that reads at a version before the
  *   writes that fit is rejected; a sixteenth of the maximum heap (at least 32 MB) when not set
  * @param tailRecords
  *   the number of recent committed records kept in memory for client replicas following the tail
  * @param tailBytes
  *   the memory for those records; a sixteenth of the maximum heap (at least 32 MB) when not set
  * @param checkpointRetention
  *   which published checkpoints and runs the store keeps for client replicas
  * @param bufferBytes
  *   the memory for blocks of run files that reads fetched, shared by all tables and indexes of a
  *   store in a folder; a quarter of the maximum heap (at least 64 MB) when not set
  */
case class OltpConfig(
    memtableBytes: Long = 64L << 20,
    maxFrozenMemtables: Int = 2,
    mergeWidth: Int = 4,
    maxGroupSize: Int = 1024,
    isolation: Isolation = Isolation.SSI,
    resolvers: Int = 1,
    resolverWindow: Long = 1000000L,
    tailRecords: Int = 100000,
    checkpointRetention: CheckpointRetention = CheckpointRetention(),
    bufferBytes: Option[Long] = None,
    resolverBytes: Option[Long] = None,
    tailBytes: Option[Long] = None
):
  def withIsolation(iso: Isolation): OltpConfig                   = copy(isolation = iso)
  def withResolvers(n: Int): OltpConfig                           = copy(resolvers = n)
  def withResolverWindow(n: Long): OltpConfig                     = copy(resolverWindow = n)
  def withMemtableBytes(n: Long): OltpConfig                      = copy(memtableBytes = n)
  def withMaxFrozenMemtables(n: Int): OltpConfig                  = copy(maxFrozenMemtables = n)
  def withMergeWidth(n: Int): OltpConfig                          = copy(mergeWidth = n)
  def withMaxGroupSize(n: Int): OltpConfig                        = copy(maxGroupSize = n)
  def withResolverBytes(n: Long): OltpConfig                      = copy(resolverBytes = Some(n))
  def noResolverBytes(): OltpConfig                               = copy(resolverBytes = None)
  def withTailBytes(n: Long): OltpConfig                          = copy(tailBytes = Some(n))
  def noTailBytes(): OltpConfig                                   = copy(tailBytes = None)
  def withTailRecords(n: Int): OltpConfig                         = copy(tailRecords = n)
  def withCheckpointRetention(r: CheckpointRetention): OltpConfig = copy(checkpointRetention = r)
  def withBufferBytes(n: Long): OltpConfig                        = copy(bufferBytes = Some(n))
  def noBufferBytes(): OltpConfig                                 = copy(bufferBytes = None)
