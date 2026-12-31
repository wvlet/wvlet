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
package wvlet.lang.engine.catalog.hosted

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.RemoteHttp
import wvlet.lang.engine.catalog.RemoteS3
import wvlet.lang.engine.catalog.StoreAccess
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.S3Credentials
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.vector.Schema
import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.cloud.iceberg.IcebergLoadedTable
import wvlet.uni.cloud.iceberg.IcebergNamespace
import wvlet.uni.cloud.iceberg.IcebergRestCatalog
import wvlet.uni.cloud.iceberg.IcebergRestConfig
import wvlet.uni.cloud.iceberg.IcebergTableId
import wvlet.uni.http.Http
import wvlet.uni.http.HttpRequest
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.util.ULID

import java.util.concurrent.ConcurrentHashMap

/**
  * The tables of an Iceberg REST catalog.
  *
  * @param vended
  *   read a table's files with the credentials that the catalog gives for it, and with no others
  * @param ownCredentials
  *   what signs the reads otherwise; None for the AWS default chain
  * @param s3
  *   the S3 settings of the connector, which win over those that the catalog sends
  * @param signingRegion
  *   the region of the catalog itself: that of its tables when nothing tells another
  * @param serverWrites
  *   whether a server, whose queries come from others, may write the tables too
  * @param whyNoOwnWrites
  *   why the user's own credentials can't write
  * @param requests
  *   sends the requests of `client`
  * @param withoutKeys
  *   what to do when the catalog gives no credentials for a table
  */
private[engine] class IcebergRestTables(
    override val name: String,
    override val defaultSchema: String,
    client: IcebergRestCatalog,
    vended: Boolean,
    ownCredentials: Option[AwsCredentialsProvider],
    s3: S3Settings,
    signingRegion: Option[String] = None,
    requests: CatalogRequests = CatalogRequests("Iceberg REST catalog"),
    withoutKeys: String =
      "Allow the principal to read its data in the catalog, or set " +
        "storageCredentials: aws in the connector to read with your own AWS credentials",
    clock: () => Long = () => System.currentTimeMillis(),
    serverWrites: Boolean = false,
    whyNoOwnWrites: Option[String] = None
) extends HostedCatalog:
  import IcebergRestTables.*

  import requests.call

  override def kind: String = requests.kind

  // Two catalogs of one name, in two profiles, never share credentials or what was read with them
  private val id = s"${name}/${ULID.newULIDString}"

  private val credentialIds = ConcurrentHashMap.newKeySet[String]()

  // Metadata files never change, so neither do the columns of one
  private val columnsOf =
    new java.util.LinkedHashMap[String, Schema](16, 0.75f, true):
      override def removeEldestEntry(e: java.util.Map.Entry[String, Schema]): Boolean =
        size() > MaxSchemas

  private def namespaceOf(schema: String): IcebergNamespace = IcebergNamespace(
    schema.split('.').toSeq
  )

  // The catalog's settings, asked for once. A wrong uri fails here, not as a missing table
  private def settings: Map[String, String] =
    try
      call(s"connect to catalog ${name}")(client.properties)
    catch
      case e: WvletLangException if e.statusCode == StatusCode.TABLE_NOT_FOUND =>
        throw StatusCode.CATALOG_NOT_FOUND.newException(e.getMessage)

  override def schemas: Seq[String] =
    settings
    call(s"list the schemas of ${name}")(client.listNamespaces()).map(_.toString)

  override def tables(schema: String): Seq[String] =
    settings
    try
      call(s"list the tables of ${name}.${schema}")(client.listTables(namespaceOf(schema))).map(
        _.name
      )
    catch
      case e: WvletLangException if e.statusCode == StatusCode.TABLE_NOT_FOUND =>
        throw StatusCode.SCHEMA_NOT_FOUND.newException(s"Schema ${name}.${schema} is not found")

  override def find(schema: String, table: String, as: String): Option[ParquetSource] = load(
    schema,
    table
  ).map(sourceOf(_, s"${name}.${schema}.${table}", as))

  // The table as the catalog has it now; None when it doesn't exist
  private def load(schema: String, table: String): Option[IcebergLoadedTable] =
    settings
    try
      Some(
        call(s"load table ${name}.${schema}.${table}")(
          client.loadTable(IcebergTableId(namespaceOf(schema), table))
        )
      )
    catch
      case e: WvletLangException if e.statusCode == StatusCode.TABLE_NOT_FOUND =>
        None

  override def columns(schema: String, table: String): Option[Schema] = find(schema, table, table)
    .map { t =>
      columnsOf.synchronized(Option(columnsOf.get(t.path))) match
        case Some(s) =>
          s
        case None =>
          val s = t.schema
          columnsOf.synchronized(columnsOf.put(t.path, s))
          s
    }

  private def sourceOf(t: IcebergLoadedTable, full: String, as: String): ParquetSource =
    val location = t
      .metadataLocation
      .getOrElse(throw failed(s"${full} has no metadata file in the ${kind}"))
    val loc =
      try
        RemoteLocation.parse(location)
      catch
        case _: WvletLangException =>
          throw unsupported(full, "its files are not in an object store")
    if loc.scheme != "s3" then
      throw unsupported(full, s"tables on ${loc.scheme}:// are not supported yet")
    val snapshot = t
      .metadata
      .get("current-snapshot-id")
      .collect {
        case JSONLong(id) if id >= 0 =>
          id
      }
    HostedTable(as, location, settingsOf(t, full, location), HostedRead(full, location, snapshot))

  private def settingsOf(t: IcebergLoadedTable, full: String, location: String): S3Settings =
    val sent   = settings ++ t.storageConfigFor(location)
    val region = regionOf(sent)
    if !vended then
      // Signed with the process's own credentials, so an endpoint that the catalog sends, which
      // would receive them, is not used
      val own = s3.copy(region = region, pathStyle = pathStyleOf(sent))
      ownCredentials.filterNot(_ => s3.anonymous).fold(own)(p => own.withCredentials(use(id, p)))
    else
      def none(): Throwable = StatusCode
        .UNAUTHENTICATED
        .newException(
          s"The ${kind} ${name} gave no storage credentials for ${full}. ${withoutKeys}"
        )
      val initial = credentialsOf(sent).getOrElse(throw none())
      def fresh() = credentialsOf(
        call(s"get storage credentials for ${full}") {
          // Not the table's old config, whose keys may have expired
          client.properties ++
            t.copy(config = Map.empty, storageCredentials = client.loadCredentials(t.id))
              .storageConfigFor(location)
        }
      )
      val provider = VendedCredentials(initial, () => fresh(), () => none(), clock)
      S3Settings(
        region = region,
        endpoint = s3.endpoint.orElse(sent.get("s3.endpoint").map(checkedEndpoint(full, _))),
        pathStyle = pathStyleOf(sent)
      ).withCredentials(use(s"${id}/${t.id}", provider))

  end settingsOf

  private def regionOf(sent: Map[String, String]): Option[String] = s3
    .region
    // Not the signing region, which is among the settings for uni's writer
    .orElse(sent.get("s3.region").filter(r => vended || !signingRegion.contains(r)))
    .orElse(sent.get("client.region"))
    .orElse(signingRegion)

  private def pathStyleOf(sent: Map[String, String]): Boolean =
    s3.pathStyle || sent.get("s3.path-style-access").exists(_.equalsIgnoreCase("true"))

  private def use(id: String, p: AwsCredentialsProvider): String =
    credentialIds.add(id)
    S3Credentials.register(id, p)
    id

  private def checkedEndpoint(full: String, url: String): String =
    if S3Settings.isEndpoint(url) && RemoteAccessPolicy.Open.allows(RemoteLocation.parse(url)) then
      url.stripSuffix("/")
    else
      throw unsupported(full, "the catalog sent an S3 endpoint that isn't an https URL")

  // Refuses to write with the catalog's keys at an http endpoint that the user didn't set. A server
  // never gets here: its `writer` refuses the catalog's keys
  private def checkWriteEndpoint(full: String, settings: Map[String, String]): Unit = settings
    .get("s3.endpoint")
    .filterNot(url => s3.endpoint.contains(url.stripSuffix("/")))
    .foreach(checkedEndpoint(full, _))

  override def writer: HostedTableWriter =
    // --allow-remote lists what queries may read
    if (RemoteAccess.policy ne RemoteAccessPolicy.Open) && (vended || !serverWrites) then
      throw StatusCode
        .PERMISSION_DENIED
        .newException(
          s"A server doesn't write to the ${kind} ${name}, only reads its tables, unless its " +
            "connector sets serverWrites: true and storageCredentials: aws"
        )
    if !vended then
      whyNoOwnWrites.foreach(why =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Can't write to the ${kind} ${name} with your own credentials: ${why}")
      )
    IcebergRestWriter(
      name,
      client,
      requests,
      (schema, table) => IcebergTableId(namespaceOf(schema), table),
      connect = () => settings,
      // Writes go by the rules of reads: S3 only, and no endpoint of the catalog that isn't https
      current =
        (schema, table) =>
          if vended then
            val full = s"${name}.${schema}.${table}"
            // A table made again by the write takes the catalog's own
            checkWriteEndpoint(full, settings)
            val found = load(schema, table)
            // The table's own endpoint wins over the connector's when uni writes
            checkWriteEndpoint(full, sentFor(found))
            found.map(sourceOf(_, full, table)).isDefined
          else
            writable(schema, table).isDefined
      ,
      files =
        Option.when(!vended)(
          IcebergRestFiles(
            writable,
            (root, table) =>
              LogDatabases.resolved(
                ObjectDatabase(root, StoreAccess(s3 = commitSettings(sentFor(table))))
              )
          )
        )
    )

  end writer

  // What the catalog sends for the files that uni writes, by the path that uni looks it up with
  private def sentFor(table: Option[IcebergLoadedTable]): Map[String, String] =
    settings ++
      table
        .map(t => t.storageConfigFor(s"${IcebergRestFiles.locationOf(t)}/metadata/"))
        .getOrElse(Map.empty)

  // How uni reaches S3 when it commits with the user's own keys: what the catalog sends wins,
  // except for the endpoint
  private def commitSettings(sent: Map[String, String]): S3Settings = s3.copy(
    region = sent.get("s3.region").orElse(s3.region).orElse(signingRegion),
    pathStyle = pathStyleOf(sent)
  )

  // The table, which the user's own credentials may write; None when it doesn't exist
  private def writable(schema: String, table: String): Option[IcebergLoadedTable] =
    val full = s"${name}.${schema}.${table}"
    val t    = load(schema, table)
    val sent = sentFor(t)
    // uni would commit with these keys, at the endpoint that came with them
    if credentialsOf(sent).exists(k => !testKeys.contains(k)) then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"Can't write ${full} with your own credentials, since the catalog gives storage " +
            "credentials for it: remove storageCredentials: aws from the connector"
        )
    // uni commits in s3.region, or else in the region of the AWS environment
    sent
      .get("client.region")
      .filter(r => s3.endpoint.isEmpty && !commitSettings(sent).region.contains(r))
      .foreach(r =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"Can't write ${full}: the catalog says that its files are in ${r}. Set s3Region: ${r} " +
              "in the connector"
          )
      )
    t.foreach(t => IcebergRestFiles.checkRoot(full, IcebergRestFiles.locationOf(t)))
    t

  end writable

  override def close(): Unit =
    credentialIds.forEach(S3Credentials.remove(_))
    credentialIds.clear()
    client.close()

end IcebergRestTables

private[lang] object IcebergRestTables:
  /** The properties that a connector of this type takes */
  private[lang] val properties: Set[String] = Set(
    "uri",
    "warehouse",
    "auth",
    "token",
    "clientId",
    "clientSecret",
    "scope",
    "oauth2ServerUri",
    "region",
    "service",
    "awsProfile",
    "roleArn",
    "externalId",
    "storageCredentials",
    "s3Region",
    "s3Endpoint",
    "s3PathStyle",
    "s3Anonymous",
    "serverWrites"
  )

  /** What signs instead of the AWS default chain: for tests, never the user's keys */
  @volatile
  private[engine] var testKeys = Option.empty[AwsCredentials]

  // How many tables' columns a catalog keeps
  private val MaxSchemas: Int = 1024

  private def failed(message: String): WvletLangException = StatusCode
    .QUERY_EXECUTION_FAILURE
    .newException(message)

  private[hosted] def unsupported(table: String, why: String): WvletLangException = StatusCode
    .NOT_IMPLEMENTED
    .newException(s"The wvlet engine can't read ${table}: ${why}")

  private def credentialsOf(settings: Map[String, String]): Option[AwsCredentials] =
    for
      key    <- settings.get("s3.access-key-id").filter(_.nonEmpty)
      secret <- settings.get("s3.secret-access-key").filter(_.nonEmpty)
    yield AwsCredentials(
      key,
      secret,
      settings.get("s3.session-token").filter(_.nonEmpty),
      settings.get("s3.session-token-expires-at-ms").flatMap(_.toLongOption)
    )

  // The manifests and manifest lists that uni puts for a commit. Each name has the random UUID of
  // one commit, and numbers that it uses once. Not uni's data files, whose names have only 32
  // random bits, so that two writers can choose the same one
  private val newFiles =
    val uuid = "[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"
    s".+/metadata/(${uuid}-(m|d|r[0-9]+-)[0-9]+|snap-[0-9]+-[0-9]+-${uuid})\\.avro".r

  /** Whether only one PUT of uni ever writes the file at `url` */
  private[hosted] def isNewFile(url: String): Boolean = newFiles.matches(url)

  /**
    * Lets no request signed with the catalog's S3 keys go to an http endpoint that the user didn't
    * set. It sees the requests of uni's writer, which takes the endpoint of a table that it creates
    * from the catalog's answer to the create
    *
    * @param own
    *   the S3 endpoint that the user set
    */
  private def checkedS3Request(catalog: String, own: Option[String])(r: HttpRequest): HttpRequest =
    val signedForS3 = r.header("Authorization").exists(_.contains("/s3/aws4_request"))
    if signedForS3 then
      val to = originOf(r.uri)
      // The bucket is the first part of the host, or of the path
      def isOwn = own
        .map(originOf)
        .exists(o =>
          to.scheme == o.scheme && to.port == o.port &&
            (to.host == o.host || to.host.endsWith(s".${o.host}"))
        )
      if !RemoteAccessPolicy.Open.allows(to) && !isOwn then
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"Can't write to ${catalog}: the catalog sent an S3 endpoint that isn't an https URL"
          )
    r

  // Without the path and the query, which may hold any character
  private def originOf(url: String): RemoteLocation =
    val host = url.indexOf("://") + 3
    RemoteLocation.parse(url.take(host) + url.drop(host).takeWhile(!"/?#".contains(_)) + "/")

  def of(c: ConnectorConfig): IcebergRestTables =
    val p      = CatalogProperties(c, properties)
    val http   = RemoteHttp.retryingNewFiles(Http.client)(isNewFile)
    val base   = IcebergRestConfig().withUri(p.uri).withHttpClient(http)
    val config = p.string("warehouse").fold(base)(base.withWarehouse)
    val auth   = p.oneOf("auth", "none", "token", "oauth2", "sigv4")
    p.onlyWith("auth", auth, "token", "token")
    p.onlyWith("auth", auth, "oauth2", "clientId", "clientSecret", "scope", "oauth2ServerUri")
    p.onlyWith("auth", auth, "sigv4", "region", "service", "awsProfile", "roleArn", "externalId")
    // What signs the catalog's requests also signs reads of files with storageCredentials: aws
    val aws =
      Option.when(auth == "sigv4")(
        testKeys.fold(p.awsCredentials)(AwsCredentialsProvider.static(_))
      )
    val signed =
      auth match
        case "token" =>
          config.withBearerToken(p.required("token"))
        case "oauth2" =>
          val o = config.withOAuth2(p.required("clientId"), p.required("clientSecret"))
          val s = p.string("scope").fold(o)(o.withOAuth2Scope)
          p.string("oauth2ServerUri").fold(s)(s.withOAuth2ServerUri)
        case "sigv4" =>
          config.withSigV4(p.required("region"), p.string("service").getOrElse("glue"), aws.get)
        case _ =>
          config
    val vended = p.oneOf("storageCredentials", "vended", "aws") == "vended"
    val s3     = p.s3Settings
    if vended && s3.anonymous then
      throw p.invalid("s3Anonymous needs storageCredentials: aws")
    val serverWrites = p.boolean("serverWrites")
    if vended && serverWrites then
      throw p.invalid("serverWrites needs storageCredentials: aws")
    // uni signs a commit's metadata files with the AWS default chain
    val whyNoOwnWrites =
      if s3.anonymous then
        Some("s3Anonymous sends none")
      else
        Seq("awsProfile", "roleArn")
          .find(p.string(_).isDefined)
          .map(k => s"writes don't support ${k} yet. Set AWS_PROFILE instead")
    // For uni's writer: what the catalog sends for a table wins over these, but its endpoint only
    // with its own keys
    val forWrites = Seq(
      "client.region" -> p.string("region").filter(_ => vended),
      "s3.region"     ->
        s3.region
          .orElse(
            if vended then
              None
            else
              p.string("region")
          ),
      "s3.endpoint" ->
        s3.endpoint
          .orElse(
            if vended then
              None
            else
              RemoteS3.environmentEndpoint
          ),
      "s3.path-style-access" -> Option.when(s3.pathStyle)("true")
    ).collect { case (k, Some(v)) =>
      k -> v
    }
    IcebergRestTables(
      c.name,
      HostedCatalog.defaultSchemaOf(c),
      p.guarded(
        IcebergRestCatalog(
          if vended then
            signed
              .withVendedCredentials
              .withVendedWritesOnly
              .withProperties(forWrites.toMap)
              .withHttpClient(http.addRequestFilter(checkedS3Request(c.name, s3.endpoint)))
          else
            val keys = testKeys
              .toSeq
              .flatMap(k =>
                Seq(
                  "s3.access-key-id"     -> k.accessKeyId,
                  "s3.secret-access-key" -> k.secretAccessKey
                )
              )
            signed.withProperties(forWrites.toMap ++ keys)
        )
      ),
      vended,
      aws,
      s3,
      signingRegion = p.string("region"),
      requests = CatalogRequests("Iceberg REST catalog", p.secrets),
      serverWrites = serverWrites,
      whyNoOwnWrites = whyNoOwnWrites
    )

  end of

end IcebergRestTables
