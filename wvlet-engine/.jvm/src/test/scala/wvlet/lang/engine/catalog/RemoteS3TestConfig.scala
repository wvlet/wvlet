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

object RemoteS3TestConfig:
  /** Sign requests with made-up keys under the settings `s`, never with the user's */
  def useFakeKeys(s: S3Settings): Unit = RemoteS3.setConfig(
    s,
    RemoteS3
      .config(s.withAnonymous(true))
      .withRegion(s.region.get)
      .withCredentials("FAKEKEY", "FAKESECRET")
  )
