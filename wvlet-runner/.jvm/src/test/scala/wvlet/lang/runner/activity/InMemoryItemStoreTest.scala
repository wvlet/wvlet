package wvlet.lang.runner.activity

/** The item store contract in memory */
class InMemoryItemStoreTest extends ItemStoreSuite:

  override protected def withStorage(body: (() => ItemStore) => Unit): Unit =
    val store = InMemoryItemStore()
    body(() => store)
