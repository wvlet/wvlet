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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.lang.engine.catalog.RemoteHttp
import wvlet.lang.engine.catalog.RemoteS3
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.lstore.LocalLogStorage
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.ObjectLogStorage
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.cloud.storage.AzureConfig
import wvlet.uni.cloud.storage.GcsConfig
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException

/**
  * How to reach an L-Store database on an object store. Credentials are never given here: `profile`
  * names an AWS profile (`~/.aws/config`, SSO included) for `s3://`, and GCS and Azure use their
  * default credential chains
  *
  * @param profile
  *   the AWS profile whose credentials sign requests to an `s3://` database
  * @param region
  *   the S3 signing region
  * @param endpoint
  *   the URL of an S3-compatible service, such as MinIO or R2
  * @param pathStyle
  *   address objects as `endpoint/bucket/key`
  */
case class DatabaseStoreOptions(
    profile: Option[String] = None,
    region: Option[String] = None,
    endpoint: Option[String] = None,
    pathStyle: Option[Boolean] = None
):
  def withProfile(p: String): DatabaseStoreOptions    = copy(profile = Some(p))
  def noProfile(): DatabaseStoreOptions               = copy(profile = None)
  def withRegion(r: String): DatabaseStoreOptions     = copy(region = Some(r))
  def noRegion(): DatabaseStoreOptions                = copy(region = None)
  def withEndpoint(e: String): DatabaseStoreOptions   = copy(endpoint = Some(e))
  def noEndpoint(): DatabaseStoreOptions              = copy(endpoint = None)
  def withPathStyle(b: Boolean): DatabaseStoreOptions = copy(pathStyle = Some(b))
  def noPathStyle(): DatabaseStoreOptions             = copy(pathStyle = None)
  def isEmpty: Boolean = profile.isEmpty && region.isEmpty && endpoint.isEmpty && pathStyle.isEmpty

object DatabaseStoreOptions:
  val default: DatabaseStoreOptions = DatabaseStoreOptions()

  /** The option names a database takes: `with profile: 'p', region: 'r'` */
  val names: Seq[String] = Seq("profile", "region", "endpoint", "path_style")

/**
  * Where an L-Store database lives: a local folder, or a prefix of an object store (`s3://`,
  * `gs://`, `az://`). An object store's database is registered in [[ObjectDatabases]], so reads of
  * its data files use the same store
  */
object LogDatabases:
  private val schemes = Set("s3", "gs", "az", "azure")

  // Stores tests give for a bucket (`s3://bucket`), so they never reach a service
  private var testStores = Map.empty[String, ObjectStore]

  /** Use `store` for every database in `bucket` (such as `s3://test`): for tests */
  private[lang] def setStore(bucket: String, store: ObjectStore): Unit = synchronized {
    testStores = testStores.updated(bucket.stripSuffix("/"), store)
  }

  /** Whether `root` is a database on an object store */
  def isObjectStore(root: String): Boolean = RemoteAccess.isRemote(root)

  /** `root` without a slash at its end, and as an absolute path when it is a local folder */
  def absoluteRoot(root: String): String =
    val r = root.stripSuffix("/")
    if isObjectStore(r) then
      r
    else
      SourceIO.absolutePath(r)

  /**
    * The storage of the database at `root`. An object store's root is checked against this
    * process's remote access policy (a server's allowed prefixes); `s3` gives the engine's S3
    * settings, which `options` override
    */
  def storage(
      root: String,
      options: DatabaseStoreOptions = DatabaseStoreOptions.default,
      s3: S3Settings = S3Settings.default
  ): LogStorage =
    if !isObjectStore(root) then
      if !options.isEmpty then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"A local L-Store database takes no store options: ${root}")
      LocalLogStorage(root)
    else
      val uri = objectUri(root)
      RemoteAccess.check(uri.toString)
      if !options.isEmpty && RemoteAccess.policy != RemoteAccessPolicy.Open then
        throw StatusCode
          .PERMISSION_DENIED
          .newException(
            "A server opens object-store databases with its own S3 settings; " +
              s"${DatabaseStoreOptions.names.mkString(", ")} are not accepted from a query"
          )
      new ObjectLogStorage(
        connect(root, uri, accessOf(uri, options, s3)),
        uri,
        LogCatalog.parallelCalls,
        RemoteHttp.newFilePut
      )

  /**
    * The storage of a log that the process's operator names at startup, such as a server's job log.
    * Queries can't name it here: this skips the remote access policy, which limits what queries
    * read, and registers no database, so a query on the same path is still checked
    */
  private[lang] def operatorStorage(root: String, s3: S3Settings = operatorS3): LogStorage =
    val uri = objectUri(root)
    new ObjectLogStorage(
      storeFor(uri, accessOf(uri, DatabaseStoreOptions.default, s3)),
      uri,
      LogCatalog.parallelCalls
    )

  /**
    * The store and the URI of the folder `root` of an object store that a profile names, for files
    * that aren't a database. Like [[operatorStorage]], it isn't open to queries
    */
  def profileFolder(root: String, s3: S3Settings): (ObjectStore, ObjectUri) =
    if !isObjectStore(root) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Not a folder under s3://, gs://, or az://: ${UrlRedaction.redact(root)}")
    val uri = objectUri(root)
    (storeFor(uri, accessOf(uri, DatabaseStoreOptions.default, s3)), uri)

  // An S3-compatible service is addressed as `endpoint/bucket/key`, since its host may be an IP
  // address
  private def operatorS3: S3Settings = S3Settings
    .default
    .withPathStyle(RemoteS3.environmentEndpoint.isDefined)

  /**
    * The folder `root` of an object store that the process's operator names at startup, with the
    * region and endpoint this process resolved, so that other processes reach the same service.
    * Like [[operatorStorage]], it isn't open to queries
    */
  def operatorFolder(root: String): ObjectDatabase =
    if !isObjectStore(root) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Not a folder under s3://, gs://, or az://: ${root}")
    val uri    = objectUri(root)
    val access = accessOf(uri, DatabaseStoreOptions.default, operatorS3)
    resolved(ObjectDatabase(uri.toString, access))

  /** The store and the URI of `d`, a folder that [[operatorFolder]] described */
  private[engine] def operatorStore(d: ObjectDatabase): (ObjectStore, ObjectUri) =
    val uri = objectUri(d.root)
    (storeFor(uri, d.access), uri)

  /**
    * Read the files of the database `d`, as the process that described them did, without opening
    * its catalog. This process's remote access policy still applies
    */
  def attach(d: ObjectDatabase): Unit = storage(d)

  /** The storage of the database `d`, reached as [[attach]] tells */
  private[engine] def storage(d: ObjectDatabase): LogStorage =
    val uri = objectUri(d.root)
    RemoteAccess.check(uri.toString)
    new ObjectLogStorage(
      connect(d.root, uri, d.access),
      uri,
      LogCatalog.parallelCalls,
      RemoteHttp.newFilePut
    )

  /**
    * The files of the folder `d`, which isn't a database: reads of it don't go through this store
    */
  private[engine] def unregistered(d: ObjectDatabase): LogStorage =
    val uri = objectUri(d.root)
    RemoteAccess.check(s"${uri}/")
    new ObjectLogStorage(
      storeFor(uri, d.access),
      uri,
      LogCatalog.parallelCalls,
      RemoteHttp.newFilePut
    )

  /**
    * `d` with the region, endpoint, and account that this process resolved from its environment, so
    * that a process with another environment reaches the same service
    */
  private[engine] def resolved(d: ObjectDatabase): ObjectDatabase =
    val a = d.access
    d.copy(access =
      objectUri(d.root).scheme match
        case "s3" =>
          a.withS3(RemoteS3.resolved(a.s3, Some(objectUri(d.root).bucket)))
        case "gs" =>
          a.withEndpoint(a.endpoint.getOrElse(GcsConfig.default.resolvedEndpoint))
        case _ =>
          try
            a.withEndpoint(a.endpoint.getOrElse(AzureConfig.default.resolvedEndpoint))
          catch
            // No account is set here: the worker's own environment names one
            case _: StorageException =>
              a
    )

  private def connect(root: String, uri: ObjectUri, access: StoreAccess): ObjectStore =
    // The files of a database are read as the server itself, whoever asks
    RemoteAccess
      .locationOf(RemoteLocation.parse(s"${uri}/"))
      .filter(_.identity.isDefined)
      .foreach { l =>
        throw StatusCode
          .PERMISSION_DENIED
          .newException(
            s"The database ${uri} is in location ${l.name}, which is read only with credentials " +
              "of each user. Keep databases outside of it"
          )
      }
    val store = storeFor(uri, access)
    ObjectDatabases.register(uri.toString, store, access)
    ObjectDatabases.register(root, store, access)
    store

  // The folder URI without a trailing `/`; `azure://` is spelled `az://`
  private def objectUri(root: String): ObjectUri =
    val u =
      try
        ObjectUri.parse(root)
      catch
        case e: IllegalArgumentException =>
          throw StatusCode.INVALID_ARGUMENT.newException(e.getMessage)
    if !schemes.contains(u.scheme) then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"An L-Store database must be a local folder or under s3://, gs://, or az://: ${root}"
        )
    val scheme =
      if u.scheme == "azure" then
        "az"
      else
        u.scheme
    u.copy(scheme = scheme, key = u.key.stripSuffix("/"))

  // One client per bucket and settings, reused by every open of its databases
  private val stores = scala.collection.mutable.HashMap.empty[(String, StoreAccess), ObjectStore]

  private def storeFor(uri: ObjectUri, access: StoreAccess): ObjectStore =
    val bucket = s"${uri.scheme}://${uri.bucket}"
    synchronized {
      testStores.get(bucket) match
        case Some(store) =>
          store
        case None =>
          stores.getOrElseUpdate((bucket, access), serviceStore(uri, access))
    }

  private def accessOf(uri: ObjectUri, o: DatabaseStoreOptions, s3: S3Settings): StoreAccess =
    uri.scheme match
      case "s3" =>
        val settings =
          Seq[S3Settings => S3Settings](
            s => o.region.fold(s)(s.withRegion),
            s => o.endpoint.fold(s)(s.withEndpoint),
            s => o.pathStyle.fold(s)(s.withPathStyle)
          ).foldLeft(s3)((s, f) => f(s))
        StoreAccess(settings, o.profile)
      case other =>
        if !o.isEmpty then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Options ${DatabaseStoreOptions.names.mkString(", ")} are for s3:// databases; " +
                s"${other}:// uses its default credentials"
            )
        StoreAccess()

  private def serviceStore(uri: ObjectUri, access: StoreAccess): ObjectStore =
    def s3 =
      val c = RemoteS3.storeConfig(uri.bucket, access.s3)
      access.profile.fold(c)(p => c.withCredentials(AwsCredentialsProvider.profile(p)))
    RemoteHttp.openStore(
      uri.scheme,
      s3,
      access.endpoint.fold(GcsConfig.default)(GcsConfig.default.withEndpoint),
      access.endpoint.fold(AzureConfig.default)(AzureConfig.default.withEndpoint)
    )

end LogDatabases
