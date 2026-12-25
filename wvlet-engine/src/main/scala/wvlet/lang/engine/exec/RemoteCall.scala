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

import wvlet.uni.http.HttpClientConfig
import wvlet.uni.http.Request
import wvlet.uni.http.Response

/** A body, or what it inflates to, is larger than the limit given */
class RemoteTooLargeException extends Exception("The response is larger than its limit")

/** Runs the network requests of a query so that a cancel doesn't wait for them */
trait RemoteCallCompat:
  /**
    * Run `body`, which blocks on the network. When the current thread's query is cancelled or
    * fails, this stops waiting and throws QUERY_CANCELLED
    */
  def run[A](body: => A): A

  /**
    * `items.map(f)`, with up to `parallelism` calls at a time, each as part of the current thread's
    * query. The first error stops the rest and is thrown; a cancel of the query stops waiting
    */
  def inParallel[A, B](items: IndexedSeq[A], parallelism: Int)(f: A => B): IndexedSeq[B]

  /** Wait before a retry, where the platform can */
  def pause(millis: Long): Unit

  /** Up to how many bytes one request may return */
  def maxResponseBytes: Int

  /** Up to how many bytes a file that is read whole may have */
  def maxWholeFileBytes: Int

  /** Whether the platform has HTTP that a query can wait for, which a browser doesn't */
  def canRequest: Boolean

  /**
    * Send `req` and read its body up to a limit, which is decided from the head, before the body is
    * read: None for a body that isn't wanted. The body of an answer that isn't 2xx is never read.
    *
    * @param onBytes
    *   called with the size of each part, before it is kept. What it throws ends the request
    * @throws RemoteTooLargeException
    *   when the body is larger
    */
  def request(
      req: Request,
      config: HttpClientConfig,
      bodyLimit: Response => Option[Int],
      onBytes: Int => Unit = _ => ()
  ): Response

  /**
    * The gunzipped `bytes`, of every member
    *
    * @throws RemoteTooLargeException
    *   when they inflate to more than `max` bytes
    */
  def gunzip(bytes: Array[Byte], max: Int, onBytes: Int => Unit = _ => ()): Array[Byte]

end RemoteCallCompat

object RemoteCall extends RemoteCallCompatImpl
