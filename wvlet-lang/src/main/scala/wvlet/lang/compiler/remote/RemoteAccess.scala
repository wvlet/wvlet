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
package wvlet.lang.compiler.remote

import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException

/** Which remote paths (`https://…`, `s3://…`) this process may read */
sealed trait RemoteAccessPolicy:
  def allows(l: RemoteLocation): Boolean

  private[remote] def whyDenied: String

/**
  * Who a server is to the store of a location, instead of its own identity there
  *
  * @param role
  *   the ARN of an IAM role that the server assumes for each user, narrowed to what that user was
  *   granted
  * @param externalId
  *   what the trust policy of a third party's role asks for
  * @param profile
  *   an AWS profile of the server, for a store without STS. Its keys can't be narrowed to a user
  */
case class LocationIdentity(
    role: Option[String] = None,
    externalId: Option[String] = None,
    profile: Option[String] = None
)

/**
  * The remote paths under `prefix`, named by the operator of a server so that an access policy can
  * grant them. A table or file in it leads to no path outside of it, whatever its metadata names:
  * whoever writes to the location could otherwise read others through the server
  */
final class StorageLocation private[remote] (
    val name: String,
    val prefix: RemoteLocation,
    val identity: Option[LocationIdentity] = None
):
  /** The prefix, such as `s3://bucket/sales/` */
  def path: String = prefix.display

  private[remote] val confined: RemoteAccessPolicy = RemoteAccessPolicy.within(this)

object RemoteAccessPolicy:
  /**
    * For a process that reads on behalf of its own user (the command line, the embedded API): every
    * path, but plain http only on this machine
    */
  case object Open extends RemoteAccessPolicy:
    override def allows(l: RemoteLocation): Boolean = l.scheme != "http" || l.isLoopback
    override private[remote] def whyDenied: String  =
      "plain http is read only from localhost; use https"

  /** For a server, which reads on behalf of others: only the paths under `prefixes` */
  final class AllowPrefixes private[RemoteAccessPolicy] (
      prefixes: Seq[RemoteLocation],
      val locations: Seq[StorageLocation],
      override private[remote] val whyDenied: String
  ) extends RemoteAccessPolicy:
    /**
      * The prefixes, those of the locations included. With [[locationPaths]], [[allowPrefixes]]
      * makes this policy from them in another process
      */
    val paths: Seq[String] = (prefixes.map(_.display) ++ locations.map(_.path)).distinct

    /** The prefix of each location by its name */
    def locationPaths: Map[String, String] = locations.map(l => l.name -> l.path).toMap

    /** The identity of each location that has one, by its name */
    def locationIdentities: Map[String, LocationIdentity] =
      locations.flatMap(l => l.identity.map(l.name -> _)).toMap

    override def allows(l: RemoteLocation): Boolean =
      prefixes.exists(covers(_, l)) || locationOf(l).isDefined

    /** The location that `l` is in. There is one at most, as locations don't overlap */
    def locationOf(l: RemoteLocation): Option[StorageLocation] = locations.find(s =>
      covers(s.prefix, l)
    )

    override def toString: String = paths.mkString(", ")

  private[remote] def covers(prefix: RemoteLocation, l: RemoteLocation): Boolean =
    prefix.storeScheme == l.storeScheme && prefix.host == l.host && prefix.port == l.port &&
      l.path.startsWith(prefix.path)

  private[remote] def within(s: StorageLocation): RemoteAccessPolicy = AllowPrefixes(
    Seq(s.prefix),
    Nil,
    s"it is outside of location ${s.name}, which the table or file that names it is in"
  )

  private val locationName = "[a-z0-9_][a-z0-9_-]*".r

  /**
    * A policy allowing the paths under `prefixes`, such as `s3://bucket/sales/` or
    * `https://data.example.com/`; nothing remote when empty. A prefix ends with `/`, so that
    * `s3://bucket/sales` can't also allow `s3://bucket/sales-private/`
    *
    * The paths under `locations`, prefixes by name, are allowed too. No location may be inside
    * another one, so that a path or a glob is always in one of them at most. `identities` are those
    * of the locations on S3 that aren't read as the server itself, by name
    *
    * @throws wvlet.lang.api.WvletLangException
    *   INVALID_ARGUMENT for a prefix that isn't one
    */
  def allowPrefixes(
      prefixes: Seq[String],
      locations: Map[String, String] = Map.empty,
      identities: Map[String, LocationIdentity] = Map.empty
  ): AllowPrefixes = AllowPrefixes(
    prefixes.map(prefixOf("--allow-remote prefix", _)),
    locationsOf(locations, identities),
    "this server reads only the remote paths its operator allows (wvlet server start --allow-remote)"
  )

  private def prefixOf(what: String, p: String): RemoteLocation =
    def invalid(why: String): Nothing =
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Invalid ${what} ${UrlRedaction.redactUrl(p)}: ${why}")
    val l = RemoteLocation.parse(p)
    if !Open.allows(l) then
      invalid(Open.whyDenied)
    if l.path.exists(c => c == '*' || c == '?' || c == '{' || c == '[') then
      invalid("a prefix has no glob characters")
    if !l.path.endsWith("/") then
      invalid("it must end with /")
    l

  private def locationsOf(
      paths: Map[String, String],
      identities: Map[String, LocationIdentity]
  ): Seq[StorageLocation] =
    def invalid(why: String): Nothing = throw StatusCode.INVALID_ARGUMENT.newException(why)
    val locations                     = paths
      .toSeq
      .sortBy(_._1)
      .map { (name, path) =>
        // Names in grants ignore the case
        if !locationName.matches(name) then
          invalid(s"Invalid location name '${name}': use lower-case letters, digits, '_', and '-'")
        val prefix = prefixOf(s"path of location ${name}", path)
        if identities.contains(name) && prefix.scheme != "s3" then
          invalid(s"Location ${name} (${prefix}) has a role or a profile, which only s3:// has")
        StorageLocation(name, prefix, identities.get(name))
      }
    for
      a <- locations
      b <- locations
      if (a ne b) && covers(a.prefix, b.prefix)
    do
      invalid(
        s"Location ${b.name} (${b.path}) is inside location ${a.name} (${a.path}): a grant on " +
          s"${a.name} would open it too. Give each location a prefix of its own"
      )
    locations

end RemoteAccessPolicy

/**
  * The process's [[RemoteAccessPolicy]]. Every place that opens a remote path asks it, so a session
  * or a connector can't choose another one: a server sets it before it runs any query.
  */
object RemoteAccess:
  @volatile
  private var processPolicy: RemoteAccessPolicy = RemoteAccessPolicy.Open

  /** The policy in effect */
  def policy: RemoteAccessPolicy = processPolicy

  /** Set the policy of the process, as a server does at startup */
  def setProcessPolicy(p: RemoteAccessPolicy): Unit = processPolicy = p

  /** Whether the operator named a location `name` */
  def hasLocation(name: String): Boolean =
    processPolicy match
      case p: RemoteAccessPolicy.AllowPrefixes =>
        p.locations.exists(_.name == name)
      case RemoteAccessPolicy.Open =>
        false

  /** The location that `l` is in */
  def locationOf(l: RemoteLocation): Option[StorageLocation] =
    processPolicy match
      case p: RemoteAccessPolicy.AllowPrefixes =>
        p.locationOf(l)
      case RemoteAccessPolicy.Open =>
        None

  /** The location that `path` is in. None too when it isn't a valid path */
  def locationOf(path: String): Option[StorageLocation] =
    processPolicy match
      case p: RemoteAccessPolicy.AllowPrefixes if p.locations.nonEmpty =>
        try
          p.locationOf(RemoteLocation.parse(path, allowQuery = true))
        catch
          case e: WvletLangException if e.statusCode == StatusCode.INVALID_ARGUMENT =>
            None
      case _ =>
        None

  /**
    * What the table or file at `l` may lead to, by the names in its metadata or by a redirect:
    * nothing outside of its location. Any path for one that is in no location
    */
  def within(l: RemoteLocation): RemoteAccessPolicy =
    processPolicy match
      case p: RemoteAccessPolicy.AllowPrefixes =>
        p.locationOf(l).fold(RemoteAccessPolicy.Open)(_.confined)
      case RemoteAccessPolicy.Open =>
        RemoteAccessPolicy.Open

  def within(path: String): RemoteAccessPolicy =
    locationOf(path).fold(RemoteAccessPolicy.Open)(_.confined)

  /** Whether the remote `path` is `folder`, or in it */
  def isIn(folder: String, path: String): Boolean = RemoteAccessPolicy.covers(
    RemoteLocation.parse(s"${folder.stripSuffix("/")}/"),
    RemoteLocation.parse(s"${path.stripSuffix("/")}/", allowQuery = true)
  )

  /** Whether `path` names something remote */
  def isRemote(path: String): Boolean = path.contains("://")

  /** The location of the remote path `path`, or an error when this process may not read it */
  def check(path: String): RemoteLocation = check(RemoteLocation.parse(path))

  /** `l`, or PERMISSION_DENIED when this process may not read it */
  def check(l: RemoteLocation): RemoteLocation = check(l, processPolicy)

  /** `l`, or PERMISSION_DENIED when `p` doesn't allow it */
  def check(l: RemoteLocation, p: RemoteAccessPolicy): RemoteLocation =
    if p.allows(l) then
      l
    else
      throw StatusCode
        .PERMISSION_DENIED
        .newException(s"Reading ${l.display} is not allowed: ${p.whyDenied}")

  /**
    * Check a file reference of a query, which may run on another engine (DuckDB, Trino) that opens
    * the path itself. With the open policy, what that engine accepts is up to it
    */
  def checkReference(path: String): Unit =
    if isRemote(path) && (processPolicy ne RemoteAccessPolicy.Open) then
      check(path)

  /** Whether the remote `path` is in a location that is read only with credentials of the user */
  def needsIdentity(path: String): Boolean =
    isRemote(path) && locationOf(path).exists(_.identity.isDefined)

  /**
    * [[checkReference]] for a path that a SQL engine opens itself, with credentials that aren't the
    * user's. So it opens none in a location with an identity
    */
  def checkOpenedByEngine(path: String): Unit =
    checkReference(path)
    if isRemote(path) then
      locationOf(path)
        .filter(_.identity.isDefined)
        .foreach { l =>
          throw StatusCode
            .PERMISSION_DENIED
            .newException(
              s"Reading ${UrlRedaction.redactUrl(path)} is not allowed here: only the wvlet " +
                s"engine reads location ${l.name}, with credentials of the user"
            )
        }

  /** Check a file that a statement writes: the policy of a server is about reading */
  def checkWrite(path: String): Unit =
    if isRemote(path) && (processPolicy ne RemoteAccessPolicy.Open) then
      throw StatusCode
        .PERMISSION_DENIED
        .newException("This server writes no remote path: " + UrlRedaction.redactUrl(path))

end RemoteAccess
