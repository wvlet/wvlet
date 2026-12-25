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
package wvlet.lang.oltp

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class ReplicaTest extends UniTest:
  private def k(s: String) = Bytes(s)

  private def write(store: OltpStore, kvs: (String, String)*): Long =
    val t = store.begin()
    kvs.foreach((key, v) => t.put(k(key), k(v)))
    t.commit()

  test("should start from the store's snapshot and follow later commits") {
    val store   = OltpStore.inMemory()
    write(store, "a" -> "1", "b" -> "1")
    write(store, "a" -> "2")
    val replica = store.newReplica()
    replica.appliedVersion shouldBe 2L
    replica.get(k("a"), 2).map(_.utf8) shouldBe Some("2")
    val v = write(store, "c" -> "3")
    replica.waitFor(v) shouldBe true
    replica.scan(KeyRange(Bytes.empty, None), v).map(_._1.utf8).toList shouldBe List("a", "b", "c")
    // It has no history before the version it started from
    intercept[WvletLangException] {
      replica.get(k("a"), 1)
    }.statusCode shouldBe StatusCode.VERSION_EXPIRED
    replica.close()
    store.close()
  }

  test("should read its own writes after a commit through it") {
    val store   = OltpStore.inMemory()
    val replica = store.newReplica()
    val t       = replica.begin()
    t.put(k("x"), k("1"))
    val v = t.commit()
    replica.appliedVersion >= v shouldBe true
    val t2 = replica.begin()
    t2.get(k("x")).map(_.utf8) shouldBe Some("1")
    t2.rollback()
    replica.close()
    store.close()
  }

  test("should check commits from replica snapshots against the store's newer writes") {
    val store   = OltpStore.inMemory(OltpConfig().withIsolation(Isolation.SSI))
    val replica = store.newReplica()
    write(store, "x" -> "0")
    replica.waitFor(store.currentVersion)
    val t = replica.begin()
    t.get(k("x"))
    write(store, "x" -> "1")
    t.put(k("y"), k("from-stale-read"))
    intercept[WvletLangException] {
      t.commit()
    }.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    replica.close()
    store.close()
  }

  test("should keep up with concurrent writers through flushes and compactions") {
    val config  = OltpConfig().withMemtableBytes(4000).withMergeWidth(2)
    val store   = OltpStore.inMemory(config)
    val replica = store.newReplica()
    val pool    = Executors.newFixedThreadPool(8)
    (0 until 8).foreach { c =>
      pool.execute { () =>
        (0 until 100).foreach(i => write(store, f"k${c}/${i % 10}" -> s"${i}"))
      }
    }
    pool.shutdown()
    pool.awaitTermination(1, TimeUnit.MINUTES) shouldBe true
    replica.waitFor(store.currentVersion) shouldBe true
    val v = store.currentVersion
    replica.scan(KeyRange(Bytes.empty, None), v).toList shouldBe
      store.scan(KeyRange(Bytes.empty, None), v).toList
    replica.lag shouldBe 0L
    replica.close()
    store.close()
  }

end ReplicaTest
