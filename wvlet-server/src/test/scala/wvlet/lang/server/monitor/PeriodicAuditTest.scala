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
import wvlet.uni.test.UniTest

class PeriodicAuditTest extends UniTest:
  private class Recorder extends AccessAudit:
    var decisions: Seq[(String, Boolean)] = Nil

    override def decided(
        principal: Principal,
        obj: SecurableObject,
        privilege: Privilege,
        allowed: Boolean
    ): Unit = decisions = decisions :+ (principal.user, allowed)

    override def changed(principal: Principal, isGrant: Boolean, grants: Seq[Grant]): Unit = ()

  test("should pass each decision on once per period") {
    var time     = 0L
    val recorder = Recorder()
    val audit    = PeriodicAudit(recorder, periodMillis = 100, now = () => time)

    def decide(user: String, allowed: Boolean): Unit = audit.decided(
      Principal(user),
      SecurableObject.connection("monitor"),
      Privilege.usage,
      allowed
    )

    decide("alice", true)
    time = 99
    // Reading again doesn't extend the period
    decide("alice", true)
    decide("alice", false)
    decide("bob", true)
    recorder.decisions shouldBe Seq("alice" -> true, "alice" -> false, "bob" -> true)
    time = 100
    decide("alice", true)
    recorder.decisions.size shouldBe 4
  }

end PeriodicAuditTest
