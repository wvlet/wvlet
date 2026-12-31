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
package wvlet.lang.server

import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobState
import wvlet.uni.test.UniTest

class NullValuesTest extends UniTest:
  private def placeIn(request: Any): Option[String] = NullValues.find("request", request)

  test("should name the place of a null in a list, a map, or a parameter") {
    placeIn(null) shouldBe Some("request")
    placeIn(JobListRequest(states = Seq(JobState.values.head, null))) shouldBe
      Some("request.states[1]")
    placeIn(JobListRequest(labels = Map("team" -> null))) shouldBe Some("request.labels.team")
    placeIn(List(Some(null))) shouldBe Some("request[0]")
  }

  test("should accept a request without a null") {
    placeIn(JobListRequest(states = JobState.values.toSeq, labels = Map("team" -> "a"))) shouldBe
      None
  }

end NullValuesTest
