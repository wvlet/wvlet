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
package wvlet.lang.engine.distributed

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.WvletEngine
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

class ClusterTokenTest extends UniTest:
  private def withFile[A](f: Path => A): A =
    val p = Files.createTempFile("cluster-token", ".txt")
    try f(p)
    finally Files.deleteIfExists(p)

  test("should send the first token of a file and accept them all") {
    withFile { p =>
      Files.writeString(p, "\n new \nold\n\n")
      val t = ClusterToken.ofFile(p.toString)
      t.current shouldBe "new"
      Seq("new", "old", "", "ne", "new\nold").map(t.accepts) shouldBe
        Seq(true, true, false, false, false)
      t.toString.contains("new") shouldBe false
    }
  }

  test("should keep the last tokens while the file has none") {
    withFile { p =>
      Files.writeString(p, "a")
      val t = ClusterToken.ofFile(p.toString, reloadMillis = 0)
      Files.writeString(p, "")
      t.current shouldBe "a"
      Files.delete(p)
      t.accepts("a") shouldBe true
      Files.writeString(p, "b")
      t.current shouldBe "b"
      t.accepts("a") shouldBe false
    }
  }

  test("should take the token from a variable or a file, not both") {
    withFile { p =>
      Files.writeString(p, "f")
      val file = ClusterToken.FileEnv -> p.toString
      val env  = ClusterToken.Env     -> "e"
      ClusterToken.fromEnv(Map.empty) shouldBe None
      ClusterToken.fromEnv(Map(env)).map(_.current) shouldBe Some("e")
      ClusterToken.fromEnv(Map(file)).map(_.current) shouldBe Some("f")
      // A template may set the variable it doesn't use to nothing
      ClusterToken.fromEnv(Map(file, ClusterToken.Env -> "")).map(_.current) shouldBe Some("f")
      Seq(
        Map(env, file),
        Map(ClusterToken.Env     -> " "),
        Map(ClusterToken.FileEnv -> s"${p}.missing")
      ).foreach { e =>
        intercept[WvletLangException](ClusterToken.fromEnv(e)).statusCode shouldBe
          StatusCode.INVALID_ARGUMENT
      }
    }
  }

  test("should change the token of a running cluster") {
    withFile { onServer =>
      withFile { onWorker =>
        def write(tokens: String*)(p: Path): Unit = Files.writeString(p, tokens.mkString("\n"))
        Seq(onServer, onWorker).foreach(write("old"))
        def token(p: Path) = ClusterToken.ofFile(p.toString, reloadMillis = 0)
        val api    = HttpCluster(WvletEngine(), ClusterOptions(), "127.0.0.1", 0, token(onServer))
        val uri    = s"http://127.0.0.1:${api.boundPort}"
        val worker = HttpCoordinatorClient(uri, token(onWorker))
        def refused(token: String): Unit =
          val c = HttpCoordinatorClient(uri, ClusterToken(token))
          intercept[WvletLangException](c.lease("w", leafOnly = false, 0, LeaseCall(1, 1)))
            .statusCode shouldBe StatusCode.PERMISSION_DENIED
        try
          worker.lease("w", leafOnly = false, 0, LeaseCall(1, 1)) shouldBe None
          refused("new")
          for
            step <- Seq(Seq("old", "new"), Seq("new", "old"), Seq("new"))
            host <- Seq(onServer, onWorker)
          do
            write(step*)(host)
            worker.lease("w", leafOnly = false, 0, LeaseCall(1, 1)) shouldBe None
          refused("old")
        finally
          api.close()
      }
    }
  }

end ClusterTokenTest
