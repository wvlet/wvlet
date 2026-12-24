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
package wvlet.lang.server.monitor

import wvlet.lang.access.AccessAudit
import wvlet.lang.access.Grant
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject

import scala.collection.mutable

/**
  * Passes a decision on to `audit` once per `periodMillis`, so that a page that polls doesn't push
  * everyone else's events out of the audit log
  */
private[monitor] class PeriodicAudit(
    audit: AccessAudit,
    periodMillis: Long,
    now: () => Long = () => System.currentTimeMillis()
) extends AccessAudit:
  private val reported = mutable
    .HashMap
    .empty[(Principal, SecurableObject, Privilege, Boolean), Long]

  override def decided(
      principal: Principal,
      obj: SecurableObject,
      privilege: Privilege,
      allowed: Boolean
  ): Unit =
    val key   = (principal, obj, privilege, allowed)
    val isDue = reported.synchronized {
      val t = now()
      reported.filterInPlace((_, at) => t - at < periodMillis)
      val isNew = !reported.contains(key)
      if isNew then
        reported.put(key, t)
      isNew
    }
    if isDue then
      audit.decided(principal, obj, privilege, allowed)

  override def changed(principal: Principal, isGrant: Boolean, grants: Seq[Grant]): Unit = audit
    .changed(principal, isGrant, grants)

end PeriodicAudit
