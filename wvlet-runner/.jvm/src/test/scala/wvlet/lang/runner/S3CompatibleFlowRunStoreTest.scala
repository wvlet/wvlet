package wvlet.lang.runner

import wvlet.lang.engine.catalog.lstore.DatabaseStoreOptions
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.uni.util.ULID

/**
  * The run store contract on a real S3 API. Runs only with `WVLET_LSTORE_S3_TEST` and
  * `WVLET_LSTORE_S3_ENDPOINT`, like `S3CompatibleStoreTest` (`design/testing.md`)
  */
class S3CompatibleFlowRunStoreTest extends FlowRunStoreSuite:

  override protected def withStorage(body: (() => FlowRunStore) => Unit): Unit =
    (sys.env.get("WVLET_LSTORE_S3_TEST"), sys.env.get("WVLET_LSTORE_S3_ENDPOINT")) match
      case (Some(prefix), Some(endpoint)) =>
        val uri     = s"${prefix.stripSuffix("/")}/flow-${ULID.newULIDString.toLowerCase}"
        val options = DatabaseStoreOptions
          .default
          .withEndpoint(endpoint)
          .withPathStyle(true)
          .withRegion(sys.env.getOrElse("AWS_REGION", "us-east-1"))
        def storage = LogDatabases.storage(uri, options)
        try body(() => LogFlowRunStore(storage))
        finally storage.deleteAll(storage.list("", limit = Int.MaxValue))
      case _ =>
        skip("Set WVLET_LSTORE_S3_TEST and WVLET_LSTORE_S3_ENDPOINT to run")
