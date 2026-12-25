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
package wvlet.lang.access

/**
  * Receives the access decisions of statements that run, for an audit log. The compiler reports
  * each strict check (`AccessCheck`; lenient walks of definitions are not reported) and each grant
  * or revoke it executes. Visibility filtering of listings is not reported. Implementations must be
  * thread-safe and must not throw.
  */
trait AccessAudit:
  /** `principal` asked for `privilege` on `obj` and was allowed or denied */
  def decided(
      principal: Principal,
      obj: SecurableObject,
      privilege: Privilege,
      allowed: Boolean
  ): Unit

  /** `principal` granted (`isGrant`) or revoked `grants` */
  def changed(principal: Principal, isGrant: Boolean, grants: Seq[Grant]): Unit

object AccessAudit:
  /** Reports nothing; the default outside a server */
  val none: AccessAudit =
    new AccessAudit:
      override def decided(
          principal: Principal,
          obj: SecurableObject,
          privilege: Privilege,
          allowed: Boolean
      ): Unit = ()

      override def changed(principal: Principal, isGrant: Boolean, grants: Seq[Grant]): Unit = ()
