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
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.vector.Schema
import wvlet.uni.cloud.unity.UnityCatalog
import wvlet.uni.cloud.unity.UnityCatalogConfig
import wvlet.uni.cloud.unity.UnityTableInfo

/**
  * The tables of one catalog of a Unity Catalog server. Iceberg tables, and Delta tables that keep
  * Iceberg metadata (UniForm), are read through the server's Iceberg REST endpoint. The keys that
  * the server gives for other tables are private to uni's client
  *
  * @param iceberg
  *   the tables of the server's Iceberg REST endpoint
  */
private[engine] class UnityTables(
    override val name: String,
    override val defaultSchema: String,
    client: UnityCatalog,
    catalog: String,
    requests: CatalogRequests,
    iceberg: IcebergRestTables
) extends HostedCatalog:
  import requests.call

  override def kind: String = requests.kind

  override def schemas: Seq[String] =
    orElse(call(s"list the schemas of ${name}")(client.listSchemas(catalog)).map(_.name))(
      StatusCode.CATALOG_NOT_FOUND.newException(s"The ${kind} ${name} has no catalog ${catalog}")
    )

  override def tables(schema: String): Seq[String] =
    orElse(
      call(s"list the tables of ${name}.${schema}")(client.listTables(catalog, schema)).map(_.name)
    )(StatusCode.SCHEMA_NOT_FOUND.newException(s"Schema ${name}.${schema} is not found"))

  override def find(schema: String, table: String, as: String): Option[ParquetSource] =
    readable(schema, table)(iceberg.find(schema, table, as))

  override def columns(schema: String, table: String): Option[Schema] =
    readable(schema, table)(iceberg.columns(schema, table))

  private def orElse[A](body: => A)(notFound: => Throwable): A =
    try
      body
    catch
      case e: WvletLangException if e.statusCode == StatusCode.TABLE_NOT_FOUND =>
        throw notFound

  // The Iceberg endpoint doesn't tell why it has no table that the catalog lists, so ask the catalog
  private def readable[A](schema: String, table: String)(body: => Option[A]): Option[A] =
    val found =
      try
        body
      catch
        case e: WvletLangException if e.statusCode == StatusCode.CATALOG_NOT_FOUND =>
          throw StatusCode
            .CATALOG_NOT_FOUND
            .newException(
              s"${e.getMessage}. Check the connector's catalog, and its icebergPath: " +
                "iceberg-rest on Databricks, iceberg on open-source Unity Catalog"
            )
        case e: WvletLangException if e.statusCode == StatusCode.QUERY_EXECUTION_FAILURE =>
          // What the catalog fails with doesn't replace the first error
          val info =
            try
              infoOf(schema, table)
            catch
              case x: WvletLangException if x.statusCode != StatusCode.QUERY_CANCELLED =>
                None
          info.foreach(checkFormat(_, schema, table))
          throw e
    found.orElse {
      infoOf(schema, table).map { t =>
        checkFormat(t, schema, table)
        throw StatusCode
          .QUERY_EXECUTION_FAILURE
          .newException(s"${name}.${schema}.${table} has no Iceberg metadata in the ${kind} yet")
      }
    }

  end readable

  private def infoOf(schema: String, table: String): Option[UnityTableInfo] =
    try
      Some(call(s"get table ${name}.${schema}.${table}")(client.getTable(catalog, schema, table)))
    catch
      case e: WvletLangException if e.statusCode == StatusCode.TABLE_NOT_FOUND =>
        None

  private def checkFormat(t: UnityTableInfo, schema: String, table: String): Unit =
    val format = t.dataSourceFormat.map(_.toUpperCase)
    val tpe    = t.tableType.map(_.toUpperCase)
    val why    =
      if format.isEmpty || tpe.exists(_.contains("VIEW")) then
        Some(s"it is a ${tpe.getOrElse("VIEW").take(32)}, which Wvlet doesn't read")
      else if format.contains("ICEBERG") || t.isUniformIceberg then
        None
      else if format.contains("DELTA") then
        Some("it is a Delta table without Iceberg metadata. Enable Iceberg reads (UniForm) on it")
      else
        Some(
          s"it is a ${format.get.take(32)} table, and only Iceberg tables and Delta tables with " +
            "Iceberg reads (UniForm) are supported"
        )
    why.foreach(w => throw IcebergRestTables.unsupported(s"${name}.${schema}.${table}", w))

  override def close(): Unit =
    iceberg.close()
    client.close()

end UnityTables

private[lang] object UnityTables:
  /** The properties that a connector of this type takes */
  private[lang] val properties: Set[String] = Set(
    "uri",
    "auth",
    "token",
    "clientId",
    "clientSecret",
    "scope",
    "oauth2ServerUri",
    "icebergPath",
    "s3Region",
    "s3Endpoint",
    "s3PathStyle"
  )

  def of(c: ConnectorConfig): UnityTables =
    val p       = CatalogProperties(c, properties)
    val catalog = c.catalog.filter(_.nonEmpty).getOrElse(throw p.invalid("set catalog"))
    val base    = UnityCatalogConfig().withUri(p.uri)
    val config  = p.string("icebergPath").fold(base)(base.withIcebergPath)
    val auth    = p.oneOf("auth", "none", "token", "oauth2")
    p.onlyWith("auth", auth, "token", "token")
    p.onlyWith("auth", auth, "oauth2", "clientId", "clientSecret", "scope", "oauth2ServerUri")
    val signed =
      auth match
        case "token" =>
          config.withToken(p.required("token"))
        case "oauth2" =>
          val o = config.withOAuthM2M(p.required("clientId"), p.required("clientSecret"))
          val s = p.string("scope").fold(o)(o.withOAuthScope)
          p.string("oauth2ServerUri").fold(s)(s.withOAuthTokenUri)
        case _ =>
          config
    val requests = CatalogRequests("Unity Catalog", p.secrets)
    val schema   = HostedCatalog.defaultSchemaOf(c)
    p.guarded {
      val client = UnityCatalog(signed)
      UnityTables(
        c.name,
        schema,
        client,
        catalog,
        requests,
        IcebergRestTables(
          c.name,
          schema,
          client.icebergCatalog(catalog),
          vended = true,
          ownCredentials = None,
          p.s3Settings,
          requests = requests,
          withoutKeys = "Check that the server can give credentials for the table's S3 location"
        )
      )
    }

  end of

end UnityTables
