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

import wvlet.lang.access.Principal
import wvlet.lang.compiler.remote.LocationIdentity
import wvlet.lang.engine.catalog.lstore.WritePrefix
import wvlet.lang.engine.catalog.lstore.WritePrefixes
import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/** Short-lived credentials for a client that reads files of the server by itself */
object FileCredentials extends LogSupport:
  /** What STS takes as the policy of a session, in characters */
  private val MaxPolicyLength = 2048

  /**
    * Credentials for `principal` that can read the objects `files` and do nothing else, or why
    * there are none. A caller checks first that the principal may read all of these files. With
    * `writes`, files that are too many to name are named by the writes that made them
    */
  def readOnly(
      identity: LocationIdentity,
      principal: Principal,
      files: Seq[String],
      s3: S3Settings,
      writes: Option[WritePrefixes] = None
  ): Either[String, AwsCredentials] =
    for
      role   <- identity.role.toRight(NoRole)
      policy <- policyOf(role, files, writes)
      c      <- assume(role, identity.externalId, principal, policy, s3)
    yield c

  /** `s3` with the region and the endpoint that a client needs to read `file` */
  def settingsFor(file: String, s3: S3Settings): S3Settings = RemoteS3.resolved(
    s3,
    Some(ObjectUri.parse(file).bucket)
  )

  /** Why a database without a role gives none */
  val NoRole: String = "the server has no role to give out for this database"

  private def assume(
      role: String,
      externalId: Option[String],
      principal: Principal,
      policy: String,
      s3: S3Settings
  ): Either[String, AwsCredentials] =
    try
      LocationCredentials
        .source
        .assume(
          LocationCredentials.RoleSession(
            role,
            externalId,
            LocationCredentials.sessionNameOf(principal.user),
            policy,
            LocationCredentials.tagsOf(principal),
            s3.region
          )
        )
        .credentials
        // Those of a session alone: keys without a token would be the server's own
        .filter(_.sessionToken.exists(_.nonEmpty))
        .toRight("the server got no credentials of a session")
    catch
      case NonFatal(e) =>
        warn(s"Can't assume ${role} for a client: ${e.getMessage}")
        Left("the server can't assume its role: ask its operator, whose log has the reason")

  /** The session policy to get exactly these objects, or why there is none */
  private[catalog] def policyOf(
      role: String,
      files: Seq[String],
      writes: Option[WritePrefixes] = None
  ): Either[String, String] =
    if files.isEmpty || !files.forall(_.startsWith("s3://")) then
      Left("its files aren't on S3")
    else if files.exists(f => f.contains('*') || f.contains('?')) then
      // They would match other objects too
      Left("the path of a file has * or ?")
    else
      val objects = files.distinct.map(ObjectUri.parse)
      val policy  = LocationCredentials.policyOfObjects(role, objects)
      if policy.length <= MaxPolicyLength then
        Right(policy)
      else
        val tooMany = s"its ${objects.size} files are more than one policy can name"
        writes match
          case None =>
            Left(s"${tooMany}: merge them with rewrite_files")
          case Some(w) =>
            policyOfWrites(role, files.distinct, w).toRight(
              s"${tooMany}, also by the writes that made them: write the table again " +
                "(from <table> save to <table>)"
            )

  // A prefix stands for the files of a write only while there is nothing else under it
  private def policyOfWrites(
      role: String,
      files: Seq[String],
      writes: WritePrefixes
  ): Option[String] =
    def policyWith(prefixes: Seq[WritePrefix]): Option[String] =
      val named = prefixes.flatMap(_.files).toSet
      Some(
        LocationCredentials.policyOfObjects(
          role,
          files.filterNot(named).map(ObjectUri.parse),
          prefixes.map(p => ObjectUri.parse(p.uri))
        )
      ).filter(_.length <= MaxPolicyLength)
    val all = writes.of(files)
    // Lists nothing when even all of the prefixes don't help
    policyWith(all).flatMap(_ => policyWith(all.filter(writes.holdsOnlyItsFiles)))

end FileCredentials
