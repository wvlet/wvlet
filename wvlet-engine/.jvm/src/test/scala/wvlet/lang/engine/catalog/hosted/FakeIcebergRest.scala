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

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import wvlet.lang.engine.RangeServer
import wvlet.lang.engine.catalog.HeldRow
import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONObject

import java.net.InetSocketAddress
import java.net.URLDecoder
import java.nio.file.Files
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

/**
  * An Iceberg REST catalog and the S3 endpoint of its tables, in this process. Table `sales.orders`
  * is a real Iceberg table: 30 rows in version 1, 60 in version 2, 55 in version 3
  */
class FakeIcebergRest extends AutoCloseable:
  case class Req(
      method: String,
      path: String,
      query: String,
      headers: Map[String, String],
      body: String
  )

  val s3       = RangeServer()
  val requests = ConcurrentLinkedQueue[Req]()

  /** The Authorization header that every request needs */
  @volatile
  var authorization = Option.empty[String]

  /** The clients that may get a token: id -> secret */
  @volatile
  var clients = Map.empty[String, String]

  @volatile
  var vend = true

  @volatile
  var expiresAt = Option.empty[Long]

  /** The S3 endpoint sent with vended credentials, none when empty */
  @volatile
  var endpoint = s3.url

  /** Answer the requests of these paths' suffixes with a status and a message */
  @volatile
  var errors = Map.empty[String, (Int, String)]

  /** The version of `sales.orders` that the nth load answers */
  @volatile
  var versionOf: Int => Int = _ => 3

  /** The tables that Unity Catalog lists in schema `sales`: name -> type, format, and properties */
  @volatile
  var unityTables = Map.empty[String, (String, Option[String], Map[String, String])]

  /** The settings sent with each table, besides vended credentials */
  @volatile
  var tableConfig = Map.empty[String, String]

  /** The S3 region sent with vended credentials */
  @volatile
  var region = "us-east-1"

  /** Where the metadata of `sales.<name>` is, for tables besides `orders` */
  @volatile
  var otherTables = Map.empty[String, String]

  /** The tables that requests created in schema `sales`: name -> metadata file and metadata */
  val stored = scala.collection.concurrent.TrieMap.empty[String, (String, JSONObject)]

  /** Runs before the next commit is checked: another writer */
  @volatile
  var beforeCommit: () => Unit = () => ()

  /** Runs after the next commit is applied */
  @volatile
  var afterCommit: () => Unit = () => ()

  /** Answer the next commit with this status, after applying it */
  @volatile
  var commitStatus = Option.empty[Int]

  /** The folder of new tables, and how their metadata files get there */
  @volatile
  var warehouse = "s3://bucket/wh"

  @volatile
  var putFile: (String, Array[Byte]) => Unit =
    (uri, bytes) => s3.put(uri.stripPrefix("s3:/"), bytes, Some(s"\"${uri.hashCode}\""))

  val loads = AtomicInteger(0)
  val keys  = AtomicInteger(0)

  private val dir     = Files.createTempDirectory("wvlet-iceberg-rest")
  private val root    = IOPath.parse(dir.resolve("orders").toString)
  private val options = ParquetDatasetWriteOptions
    .default
    .withTableFormat(ParquetTableFormat.Iceberg)
    .withPartitionBy("place")
    .withTableProperties(Map("format-version" -> "2"))

  private def rows(from: Int) = (from until from + 30).map(i =>
    HeldRow(i, Seq("a", "b", "c")(i % 3))
  )

  Parquet.writeDataset(root.path, rows(0), options)
  Parquet.writeDataset(root.path, rows(30), options.withMode(ParquetWriteMode.Append))
  Iceberg.deleteRows(root.path, ParquetFilter.col("id") < 5L)

  private val files: Seq[(String, Array[Byte])] =
    def walk(p: IOPath, names: Seq[String]): Seq[(String, Array[Byte])] =
      if FileSystem.isDirectory(p) then
        FileSystem.list(p).flatMap(c => walk(c, names :+ c.fileName))
      else
        Seq(names.mkString("/") -> FileSystem.readBytes(p))
    walk(root, Nil)

  private val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 256)
  server.setExecutor(
    Executors.newCachedThreadPool { (r: Runnable) =>
      val t = Thread(r, "fake-iceberg-rest")
      t.setDaemon(true)
      t
    }
  )

  server.createContext(
    "/",
    x =>
      try answer(x)
      finally x.close()
  )

  server.start()

  val uri: String = s"http://localhost:${server.getAddress.getPort}/iceberg"

  /** The same tables behind a Unity Catalog server, as its catalog `main` */
  val unityUri: String = s"http://localhost:${server.getAddress.getPort}"

  reset()

  def reset(): Unit =
    s3.reset()
    s3.objects.clear()
    s3.writable = true
    stored.clear()
    beforeCommit = () => ()
    afterCommit = () => ()
    commitStatus = None
    // An S3 client sends the `=` of a key as %3D
    files.foreach((n, b) =>
      s3.put(s"/bucket/orders/${n.replace("=", "%3D")}", b, Some(s"\"${n.hashCode}\""))
    )
    requests.clear()
    authorization = None
    clients = Map.empty
    vend = true
    expiresAt = None
    endpoint = s3.url
    region = "us-east-1"
    tableConfig = Map.empty
    errors = Map.empty
    versionOf = _ => 3
    otherTables = Map.empty
    val uniform = Map("delta.universalFormat.enabledFormats" -> "iceberg")
    unityTables = Map(
      "orders" -> ("MANAGED", Some("DELTA"), uniform),
      "plain"  -> ("MANAGED", Some("DELTA"), Map.empty),
      "csv"    -> ("EXTERNAL", Some("CSV"), Map.empty),
      "late"   -> ("MANAGED", Some("DELTA"), uniform),
      "v"      -> ("VIEW", None, Map.empty),
      "v2"     -> ("VIEW", Some("UNKNOWN_DATA_SOURCE_FORMAT"), Map.empty)
    )
    loads.set(0)
    keys.set(0)

  end reset

  def count(suffix: String): Int = requests.asScala.count(_.path.endsWith(suffix))

  /** The access keys that signed the requests to S3 */
  def s3Keys: Set[String] =
    s3.requests
      .asScala
      .map(_.headers.get("authorization"))
      .map {
        case Some(s"AWS4-HMAC-SHA256 Credential=${key}/${_}") =>
          key
        case _ =>
          "unsigned"
      }
      .toSet

  private def q(s: String) = s"\"${JSON.quoteJSONString(s)}\""

  private def answer(x: HttpExchange): Unit =
    val uri  = x.getRequestURI
    val path = uri.getRawPath.stripPrefix("/iceberg").stripPrefix(s"${UnityApi}/iceberg-rest")
    val req  = Req(
      x.getRequestMethod,
      path,
      Option(uri.getRawQuery).getOrElse(""),
      x.getRequestHeaders.asScala.map((k, v) => k.toLowerCase -> v.asScala.mkString(",")).toMap,
      String(x.getRequestBody.readAllBytes(), "UTF-8")
    )
    requests.add(req)
    val (status, body) = respond(req)
    val bytes          = body.getBytes("UTF-8")
    x.getResponseHeaders.set("Content-Type", "application/json")
    x.sendResponseHeaders(
      status,
      if bytes.isEmpty then
        -1
      else
        bytes.length
    )
    x.getResponseBody.write(bytes)

  private val UnityApi       = "/api/2.1/unity-catalog"
  private val UnitySchemas   = s"${UnityApi}/schemas"
  private val UnityTableList = s"${UnityApi}/tables"

  private def unityTable(name: String): Option[String] = unityTables
    .get(name)
    .map { (tpe, format, properties) =>
      val f = format.map(x => s""", "data_source_format": "${x}"""").mkString
      val p = properties.map((k, v) => s"${q(k)}: ${q(v)}").mkString(", ")
      s"""{"catalog_name": "main", "schema_name": "sales", "name": ${q(name)},
         |"table_type": "${tpe}"${f}, "properties": {${p}}}""".stripMargin
    }

  private def error(status: Int, message: String): (Int, String) = (
    status,
    s"""{"error": {"message": ${q(message)}, "type": "TestException", "code": ${status}}}"""
  )

  private def store(name: String, metadata: JSONObject): (String, JSONObject) =
    val folder = FakeTableMetadata.str(metadata, "location").get
    val file   = s"${folder}/metadata/${java.util.UUID.randomUUID()}.metadata.json"
    val bytes  = metadata.toJSON.getBytes("UTF-8")
    putFile(file, bytes)
    stored(name) = (file, metadata)
    stored(name)

  private def createTable(r: Req): (Int, String) =
    val o    = JSON.parse(r.body).asInstanceOf[JSONObject]
    val name = FakeTableMetadata.str(o, "name").get
    if stored.contains(name) then
      error(409, s"Table ${name} already exists")
    else
      val m = FakeTableMetadata.create(
        o,
        s"${warehouse}/${name}",
        java.util.UUID.randomUUID().toString
      )
      if o.get("stage-create").exists(_.toJSON == "true") then
        (200, answerOf(None, m.toJSON))
      else
        val (file, _) = store(name, m)
        (200, loaded(file, m.toJSON))

  private def commit(r: Req, name: String): (Int, String) =
    val before = beforeCommit
    beforeCommit = () => ()
    before()
    val o       = JSON.parse(r.body).asInstanceOf[JSONObject]
    val current = stored.get(name).map(_._2)
    FakeTableMetadata.failedRequirement(current, FakeTableMetadata.objects(o, "requirements")) match
      case Some(failed) =>
        error(409, s"Requirement failed: ${failed}")
      case None =>
        val (file, m) = store(
          name,
          FakeTableMetadata.applyUpdates(
            current.getOrElse(JSONObject(Seq.empty)),
            FakeTableMetadata.objects(o, "updates"),
            System.currentTimeMillis()
          )
        )
        val after = afterCommit
        afterCommit = () => ()
        after()
        val status = commitStatus
        commitStatus = None
        status match
          case Some(s) =>
            error(s, "timed out")
          case None =>
            (200, loaded(file, m.toJSON))

  private def respond(r: Req): (Int, String) =
    val failure = errors.collectFirst {
      case (suffix, (status, message)) if r.path.endsWith(suffix) =>
        error(status, message)
    }
    if failure.isDefined then
      failure.get
    else if r.path == "/v1/oauth/tokens" then
      val form =
        r.body
          .split('&')
          .collect { case s"${k}=${v}" =>
            k -> URLDecoder.decode(v, "UTF-8")
          }
          .toMap
      if form.get("client_id").flatMap(clients.get) == form.get("client_secret") then
        (200, """{"access_token": "issued", "token_type": "bearer", "expires_in": 3600}""")
      else
        (401, """{"error": "invalid_client", "error_description": "bad client"}""")
    else if r.path == "/oidc/v1/token" then
      val basic = r.headers.get("authorization").map(_.stripPrefix("Basic ")).getOrElse("")
      String(java.util.Base64.getDecoder.decode(basic), "UTF-8") match
        case s"${id}:${secret}" if clients.get(id).contains(secret) =>
          (200, """{"access_token": "issued", "token_type": "bearer", "expires_in": 3600}""")
        case _ =>
          (401, """{"error": "invalid_client", "error_description": "bad client"}""")
    else if authorization.exists(a => !r.headers.get("authorization").contains(a)) then
      error(401, s"not authorized: ${r.headers.getOrElse("authorization", "")}")
    else
      r.path match
        case "/v1/config" if r.query.contains("warehouse=nope") =>
          error(404, "no such catalog")
        case UnitySchemas if r.query.contains("catalog_name=main") =>
          (200, """{"schemas": [{"catalog_name": "main", "name": "sales"}]}""")
        case UnityTableList if r.query.contains("schema_name=sales") =>
          (200, s"""{"tables": [${unityTables.keys.flatMap(unityTable).mkString(", ")}]}""")
        case s"/api/2.1/unity-catalog/tables/main.sales.${t}" if unityTables.contains(t) =>
          (200, unityTable(t).get)
        case "/v1/config" =>
          (200, """{"defaults": {}, "overrides": {"prefix": "p"}}""")
        // One item a page
        case "/v1/p/namespaces" =>
          if r.query.contains("pageToken=2") then
            (200, """{"namespaces": [["web"]]}""")
          else
            (200, """{"namespaces": [["sales"]], "next-page-token": "2"}""")
        case "/v1/p/namespaces/sales/tables" if r.method == "POST" =>
          createTable(r)
        case s"/v1/p/namespaces/sales/tables/${t}" if r.method == "POST" =>
          commit(r, t)
        case s"/v1/p/namespaces/sales/tables/${t}" if r.method == "DELETE" =>
          if stored.remove(t).isDefined then
            (204, "")
          else
            error(404, "no such table")
        case s"/v1/p/namespaces/sales/tables/${t}" if stored.contains(t) =>
          val (file, m) = stored(t)
          (200, loaded(file, m.toJSON))
        case "/v1/p/namespaces/sales/tables" =>
          val names = ("orders" +: (otherTables.keys ++ stored.keys).toSeq.sorted)
          val items = names.map(n => s"""{"namespace": ["sales"], "name": ${q(n)}}""")
          (200, s"""{"identifiers": [${items.mkString(", ")}]}""")
        case "/v1/p/namespaces/sales/tables/orders" |
            "/v1/p/namespaces/sales%1Femea/tables/orders" =>
          val file = s"metadata/v${versionOf(loads.incrementAndGet())}.metadata.json"
          val json = files.collectFirst { case (`file`, b) =>
            String(b, "UTF-8")
          }
          (200, loaded(s"s3://bucket/orders/${file}", json.get))
        case s"/v1/p/namespaces/sales/tables/${t}" if otherTables.contains(t) =>
          (200, loaded(otherTables(t), """{"format-version": 2}"""))
        case _ =>
          error(404, "no such table or namespace")
    end if

  end respond

  private def loaded(location: String, metadata: String): String = answerOf(
    Some(location),
    metadata
  )

  private def answerOf(location: Option[String], metadata: String): String =
    val at     = location.map(l => s""""metadata-location": ${q(l)}, """).mkString
    val config = tableConfig.map((k, v) => s"${q(k)}: ${q(v)}").mkString(", ")
    s"""{${at}"metadata": ${metadata},
       |"config": {${config}}, "storage-credentials": [${credential.mkString}]}""".stripMargin

  private def credential: Option[String] =
    Option.when(vend) {
      val expires = expiresAt.map(e => s""", "s3.session-token-expires-at-ms": "${e}"""").mkString
      val sentEndpoint =
        if endpoint.isEmpty then
          ""
        else
          s""""s3.endpoint": ${q(endpoint)},"""
      s"""{"prefix": "s3://bucket/", "config": {"s3.access-key-id": "VENDED${keys
          .incrementAndGet()}",
       |"s3.secret-access-key": "vended-secret", "s3.session-token": "vended-session",
       |"s3.region": ${q(region)}, ${sentEndpoint}
       |"s3.path-style-access": "true"${expires}}}""".stripMargin
    }

  override def close(): Unit =
    server.stop(0)
    s3.close()

end FakeIcebergRest
