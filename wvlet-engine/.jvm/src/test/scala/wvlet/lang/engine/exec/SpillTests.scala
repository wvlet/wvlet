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
package wvlet.lang.engine.exec

import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.QueryPlans
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.file.Files

/** Tests of operators that spill to a folder, which is removed after them */
trait SpillTests extends UniTest with QueryPlans:
  protected val spillRoot: File =
    Files.createTempDirectory(s"wvlet-${getClass.getSimpleName}").toFile

  override protected def afterAll: Unit = FileSystem.deleteRecursively(
    IOPath.parse(spillRoot.getPath)
  )

  override protected lazy val compiler: Compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  /** An engine with a memory pool of its own, which spills to the folder of the test */
  protected def spillingEngine(opts: OptimizerOptions, tables: Seq[TableSource]): WvletEngine =
    val e = WvletEngine(optimizer = opts)
      .withMemoryPool(MemoryPool())
      .withSpillDirectory(spillRoot.getPath)
    tables.foreach(e.catalog.register)
    e

  /** The folders that queries left behind or still use */
  protected def spillFolders: Seq[String] = Option(spillRoot.list()).map(_.toSeq).getOrElse(Nil)

end SpillTests
