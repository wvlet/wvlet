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

/** Scala.js has no file I/O: queries never spill, and fail past their memory limit as before */
trait SpillCompatImpl extends SpillCompat:
  def isSupported: Boolean                                            = false
  def maxHeapBytes: Long                                              = Long.MaxValue
  def defaultThresholdBytes: Long                                     = Long.MaxValue
  def defaultScanDecodeBudgetBytes: Long                              = Long.MaxValue
  def defaultDirectory: String                                        = ""
  def newSpace(directory: String, latin1Strings: Boolean): SpillSpace =
    throw UnsupportedOperationException("Scala.js cannot spill to files")

  def inflatedFiles: InflatedFiles =
    throw UnsupportedOperationException("Scala.js cannot spill to files")
