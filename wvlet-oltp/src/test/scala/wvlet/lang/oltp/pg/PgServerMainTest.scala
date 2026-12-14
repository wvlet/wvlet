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
package wvlet.lang.oltp.pg

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.oltp.OltpTestDirs
import wvlet.uni.test.UniTest

class PgServerMainTest extends UniTest:

  test("should refuse a store folder that is already open") {
    val dir           = OltpTestDirs.newDir("pg-lock")
    val o             = PgServerMain.parse(Seq(s"--dir=${dir.path}"))
    val (store, lock) = PgServerMain.openStore(o)
    try
      lock.isDefined shouldBe true
      val e = intercept[WvletLangException](PgServerMain.openStore(o))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain "already open"
    finally
      store.close()
      lock.foreach(_.release())
    // Released, the folder opens again
    val (again, lock2) = PgServerMain.openStore(o)
    again.close()
    lock2.foreach(_.release())
  }

  test("should open an in-memory store without a lock") {
    val (store, lock) = PgServerMain.openStore(PgServerMain.Options())
    lock shouldBe None
    store.close()
  }

end PgServerMainTest
