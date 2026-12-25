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
package wvlet.lang.runner.compat

/** A task started by a [[Prefetcher]]: [[get]] waits for its value or throws its failure */
private[runner] trait Pending[A]:
  def get(): A

/** Runs tasks ahead of their use, up to a number at once */
private[runner] trait Prefetcher extends AutoCloseable:
  def start[A](task: () => A): Pending[A]

/**
  * Fetching result batches ahead: on threads on the JVM, and when they are read on Scala.js and
  * Native, whose sync HTTP clients send one request at a time
  */
private[runner] object Prefetch extends PrefetchCompatImpl

/** Runs each task when its value is read */
private[runner] object NoPrefetcher extends Prefetcher:
  def start[A](task: () => A): Pending[A] =
    new Pending[A]:
      private lazy val value: A = task()
      def get(): A              = value

  override def close(): Unit = ()
