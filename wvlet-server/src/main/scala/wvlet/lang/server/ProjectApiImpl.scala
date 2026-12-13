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

/** [[ProjectApi]] over the server's [[ProjectStore]] */
class ProjectApiImpl(store: ProjectStore) extends ProjectApi:
  override def startDeploy(request: DeployStartRequest): DeployStartResponse = store.startDeploy(
    request
  )

  override def uploadChunk(request: DeployChunkRequest): DeployChunkResponse = store.uploadChunk(
    request
  )

  override def finishDeploy(request: DeployFinishRequest): ProjectRevisionInfo = store.finishDeploy(
    request
  )

  override def listProjects: List[ProjectInfo] = store.listProjects

  override def listRevisions(request: ProjectRequest): List[ProjectRevisionInfo] = store
    .listRevisions(request.project)

  override def activateRevision(request: ActivateRevisionRequest): ProjectRevisionInfo = store
    .activateRevision(request.project, request.revision)
