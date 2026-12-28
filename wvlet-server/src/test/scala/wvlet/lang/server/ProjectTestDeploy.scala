package wvlet.lang.server

import wvlet.lang.access.Principal
import wvlet.lang.api.v1.project.ProjectApi.*
import wvlet.lang.engine.expr.Encoding
import wvlet.uni.util.Base64

/** Deploys files to a [[ProjectStore]] through its three-call upload protocol, for tests */
object ProjectTestDeploy:
  def deploy(
      store: ProjectStore,
      manifestText: String,
      files: Map[String, String],
      commit: Option[String] = None,
      activate: Boolean = true,
      principal: Principal = Principal.admin,
      deployer: Option[String] = Some("ci")
  ): ProjectRevisionInfo =
    val bytes   = files.view.mapValues(_.getBytes("UTF-8")).toMap
    val started = store.startDeploy(
      DeployStartRequest(
        manifest = manifestText,
        files = bytes.map((p, b) => DeployFile(p, b.length.toLong, Encoding.sha256(b))).toList,
        gitCommit = commit,
        deployer = deployer
      ),
      principal
    )
    bytes.foreach { (p, b) =>
      b.grouped(MaxChunkBytes)
        .foldLeft(0L) { (offset, chunk) =>
          store.uploadChunk(
            DeployChunkRequest(started.deployId, p, offset, Base64.encode(chunk)),
            principal
          )
          offset + chunk.length
        }
    }
    store.finishDeploy(DeployFinishRequest(started.deployId, activate), principal)

  end deploy

end ProjectTestDeploy
