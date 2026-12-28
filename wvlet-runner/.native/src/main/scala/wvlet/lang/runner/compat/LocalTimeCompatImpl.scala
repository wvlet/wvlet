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
package wvlet.lang.runner.compat

import scala.scalanative.meta.LinktimeInfo
import scala.scalanative.posix.sys.types.time_t
import scala.scalanative.posix.time.localtime_r
import scala.scalanative.posix.time.tm
import scala.scalanative.posix.timeOps.tmOps
import scala.scalanative.unsafe.*
import scala.scalanative.unsigned.*
import wvlet.lang.engine.vector.ValueOps

private[runner] trait LocalTimeCompatImpl extends LocalTimeCompat:
  override protected def systemOffsetSeconds(epochMillis: Long): Int =
    val local = stackalloc[tm]()
    val epoch = Math.floorDiv(epochMillis, 1000L)
    // Scala Native has no localtime_r on Windows: only a link-time condition leaves the call out
    if LinktimeInfo.isWindows then
      val seconds = stackalloc[Long]()
      !seconds = epoch
      WindowsTime.localtime64(local, seconds)
    else
      val seconds = stackalloc[time_t]()
      !seconds = epoch.toSize
      localtime_r(seconds, local)
    val days = ValueOps.daysFromCivil(local.tm_year + 1900, local.tm_mon + 1, local.tm_mday).toLong
    (days * 86400L + local.tm_hour * 3600L + local.tm_min * 60L + local.tm_sec - epoch).toInt

end LocalTimeCompatImpl

/**
  * Local time of the Windows C runtime
  */
@extern
private[runner] object WindowsTime:
  @name("_localtime64_s")
  def localtime64(result: Ptr[tm], seconds: Ptr[Long]): CInt = extern
