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

import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.AwsCredentialsProvider

import java.util.concurrent.ConcurrentHashMap

/**
  * The credentials providers that [[S3Settings.credentials]] names. Settings are cache keys and are
  * printed, so they hold an id instead of keys
  */
private[engine] object S3Credentials:
  private val providers = ConcurrentHashMap[String, AwsCredentialsProvider]()

  /** Name `p`, replacing the provider that `id` named before */
  def register(id: String, p: AwsCredentialsProvider): Unit = providers.put(id, p)

  def remove(id: String): Unit =
    providers.remove(id)
    RemoteS3.forget(id)

  /**
    * The credentials of the provider that `id` names when they are asked for. None, which signs
    * nothing, never stands for a provider that is gone
    */
  def provider(id: String): AwsCredentialsProvider =
    new AwsCredentialsProvider:
      override def name: String                        = "catalog"
      override def credentials: Option[AwsCredentials] =
        val p = providers.get(id)
        if p == null then
          throw IllegalStateException("The catalog that gave these credentials is closed")
        p.credentials

end S3Credentials
