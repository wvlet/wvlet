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

import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.lstore.ObjectLogStorage

/** A database under a prefix of an in-memory object store, as on S3 */
private def objectStorage(): LogStorage = ObjectLogStorage(
  MemoryObjectStore(),
  "s3://bucket/dbs/db"
)

class ObjectStoreBranchUsageTest extends BranchUsageTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreCatalogFullRootsTest extends CatalogFullRootsTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreCatalogRootsTest extends CatalogRootsTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreCatalogTruncationTest extends CatalogTruncationTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogCatalogBranchTest extends LogCatalogBranchTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogCatalogCheckTest extends LogCatalogCheckTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogCatalogExpiryTest extends LogCatalogExpiryTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogCatalogModelTest extends LogCatalogModelTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogCatalogOrphansTest extends LogCatalogOrphansTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogCatalogTest extends LogCatalogTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreLogProtocolTest extends LogProtocolTest:
  override protected def newStorage(): LogStorage = objectStorage()

class ObjectStoreStagedChangesTest extends StagedChangesTest:
  override protected def newStorage(): LogStorage = objectStorage()
