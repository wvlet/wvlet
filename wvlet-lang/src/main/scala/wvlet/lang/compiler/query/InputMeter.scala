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
package wvlet.lang.compiler.query

/** Told what a query reads while it runs, to stop it at a limit */
trait InputMeter:
  /**
    * The query reads `bytes` more. Called from any thread that works for it, also one that holds
    * locks, so this may neither block nor throw
    */
  def read(bytes: Long): Unit

  /** Fails if the query may not read on */
  def check(): Unit

object InputMeter:
  /** Without a limit */
  val none: InputMeter =
    new InputMeter:
      override def read(bytes: Long): Unit = {}
      override def check(): Unit           = {}
