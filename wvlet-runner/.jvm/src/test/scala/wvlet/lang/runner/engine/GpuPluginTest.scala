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
package wvlet.lang.runner.engine

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** `wvlet install gpu`: picking the cudf build, and where it goes */
class GpuPluginTest extends UniTest:

  test("should read the CUDA version that nvidia-smi reports") {
    val header = "| NVIDIA-SMI 580.95.05    Driver Version: 580.95.05      CUDA Version: 13.0     |"
    GpuPlugin.parseCudaVersion(header) shouldBe Some(13)
    GpuPlugin.parseCudaVersion("CUDA Version: 12.8") shouldBe Some(12)
    GpuPlugin.parseCudaVersion("No devices were found") shouldBe None
  }

  test("should pin a checksum for every cudf build it installs") {
    CudfVersions.sha256.keySet shouldBe Set("cuda12", "cuda12-arm64", "cuda13", "cuda13-arm64")
    CudfVersions.sha256.values.foreach(_.length shouldBe 64)
    GpuPlugin.cudfJarName("cuda13-arm64") shouldBe s"cudf-${CudfVersions.version}-cuda13-arm64.jar"
  }

  test("should reject an unknown cudf build before downloading") {
    val e = intercept[WvletLangException] {
      GpuPlugin.install(Some("cuda11"), repository = "http://localhost:1/none")
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "cuda12, cuda12-arm64, cuda13, cuda13-arm64"
  }

  test("should not count the plugin as installed without the CLI package's plugin jar") {
    // sbt runs have no prog.home, so the plugin jar of a CLI package is never there
    GpuPlugin.bundledJars shouldBe Nil
    GpuPlugin.isInstalled shouldBe false
  }

end GpuPluginTest
