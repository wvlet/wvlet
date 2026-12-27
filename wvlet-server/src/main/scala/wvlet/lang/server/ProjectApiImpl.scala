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

import wvlet.lang.api.v1.project.ProjectApi
import wvlet.lang.api.v1.project.ProjectApi.*
import wvlet.lang.server.auth.Authenticator.principalOf
import wvlet.uni.http.RequestAttributes

/** [[ProjectApi]] over the server's [[ProjectStore]], as the principal of each request */
class ProjectApiImpl(store: ProjectStore) extends ProjectApi:
  override def startDeploy(
      request: DeployStartRequest,
      attributes: RequestAttributes
  ): DeployStartResponse = store.startDeploy(request, principalOf(attributes))

  override def uploadChunk(
      request: DeployChunkRequest,
      attributes: RequestAttributes
  ): DeployChunkResponse = store.uploadChunk(request, principalOf(attributes))

  override def finishDeploy(
      request: DeployFinishRequest,
      attributes: RequestAttributes
  ): ProjectRevisionInfo = store.finishDeploy(request, principalOf(attributes))

  override def listProjects(attributes: RequestAttributes): List[ProjectInfo] = store.listProjects(
    principalOf(attributes)
  )

  override def listRevisions(
      request: ProjectRequest,
      attributes: RequestAttributes
  ): List[ProjectRevisionInfo] = store.listRevisions(request.project, principalOf(attributes))

  override def activateRevision(
      request: ActivateRevisionRequest,
      attributes: RequestAttributes
  ): ProjectRevisionInfo = store.activateRevision(
    request.project,
    request.revision,
    principalOf(attributes)
  )

end ProjectApiImpl
