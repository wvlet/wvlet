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
package wvlet.lang.engine

import wvlet.lang.api.WvletLangException
import wvlet.uni.io.CRC32
import wvlet.uni.test.UniTest

import java.lang.management.ManagementFactory
import java.nio.ByteBuffer

/**
  * Tests that readers of files and messages end in an error at any bytes, soon, and without taking
  * much more memory than the bytes. A fixed seed keeps the runs of pull requests the same;
  * `.github/workflows/fuzz.yml` runs longer with fresh seeds. See design/testing.md
  */
trait ReaderFuzzTest extends UniTest:
  protected def corpusDir: String = "wvlet-engine/src/test/resources/fuzz"

  override protected def fuzzConfig = super
    .fuzzConfig
    .withSeed(1)
    .withSlowInputMillis(2000)
    .withCorpusDir(corpusDir)
    .withExpectedCases { case _: WvletLangException =>
    }

  private val threads = ManagementFactory
    .getThreadMXBean
    .asInstanceOf[com.sun.management.ThreadMXBean]

  /** The memory a reader may allocate for each byte it reads, and for any input */
  protected val bytesPerByte: Long = 512
  protected val freeBytes: Long    = 8L << 20

  /** Runs `read` of `bytes` and fails when it allocates too much, also when it fails */
  protected def bounded(bytes: Array[Byte], more: Long = 0)(read: => Any): Unit =
    val before = threads.getCurrentThreadAllocatedBytes
    try
      read
    finally
      val used  = threads.getCurrentThreadAllocatedBytes - before
      val limit = freeBytes + more + bytes.length * bytesPerByte
      if used > limit then
        fail(s"Reading ${bytes.length} bytes allocated ${used} bytes, over the limit of ${limit}")

  /** `bytes` with its last 4 bytes set to the CRC32 of the others, so that checksums pass */
  protected def sealedBytes(bytes: Array[Byte]): Array[Byte] =
    if bytes.length < 4 then
      bytes
    else
      val out = bytes.clone()
      ByteBuffer.wrap(out).putInt(out.length - 4, CRC32.compute(out, 0, out.length - 4))
      out

end ReaderFuzzTest
