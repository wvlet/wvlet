package wvlet.lang.engine.catalog.hosted

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.engine.FailureCodes
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.uni.test.UniTest

/** Tests of hosted catalogs on an in-process Iceberg REST server */
trait RestCatalogSuite extends UniTest with FailureCodes:
  protected val fake: FakeIcebergRest = FakeIcebergRest()

  override protected def afterAll: Unit = fake.close()

  /** Starts a test without what the server and the file caches know */
  protected def fresh(): Unit =
    fake.reset()
    RemoteFiles.clear()

  /** Runs `body` with a catalog, and closes it */
  protected def withCatalogOf[A](config: ConnectorConfig)(body: HostedCatalog => A): A =
    val c = HostedCatalog.of(config)
    try body(c)
    finally c.close()

end RestCatalogSuite
