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

import java.util.concurrent.atomic.AtomicLong

/**
  * The clock by which file versions and folder listings grow old
  * ([[ParquetSource.VersionRecheckNanos]]). Tests advance it instead of sleeping
  */
private[engine] object VersionClock:
  private val advanced = AtomicLong(0L)

  def nanoTime(): Long = System.nanoTime() + advanced.get()

  /** Let `nanos` pass at once, for tests */
  def advance(nanos: Long): Unit = advanced.addAndGet(nanos)
