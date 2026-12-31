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
package wvlet.lang.ui.server

import org.scalajs.dom

import scala.concurrent.Future
import scala.concurrent.Promise
import scala.scalajs.concurrent.JSExecutionContext.Implicits.queue
import scala.scalajs.js

/** A call that a page made: the name of the method, and the JSON of its request */
case class FakeCall(method: String, body: String)

/** Stands in for the server of a page under test */
object FakeServer:

  def afterMillis(millis: Int): Future[Unit] =
    val p = Promise[Unit]()
    js.timers.setTimeout(millis)(p.success(()))
    p.future

  /**
    * Runs `body` with a server that gives the JSON, or the HTTP status, of `answer`. Calls it
    * doesn't know fail with 501
    */
  def use[A](answer: PartialFunction[FakeCall, Future[String | Int]])(
      body: => Future[A]
  ): Future[A] =
    val window   = js.Dynamic.global.window
    val original = window.fetch
    val fake: js.Function2[js.Any, dom.RequestInit, js.Promise[dom.Response]] =
      (url, init) =>
        val call = FakeCall(
          url.toString.split("/").last,
          init
            .body
            .toOption
            .map(b =>
              js.Dynamic
                .newInstance(js.Dynamic.global.TextDecoder)()
                .decode(b.asInstanceOf[js.Any])
                .toString
            )
            .getOrElse("")
        )
        import js.JSConverters.*
        answer
          .applyOrElse(call, _ => Future.successful[String | Int](501))
          .map { a =>
            val (code, json) =
              a match
                case i: Int =>
                  (i, "{}")
                case s: String =>
                  (200, s)
            dom.Response(
              json,
              new dom.ResponseInit:
                status = code
                headers = js.Dictionary("Content-Type" -> "application/json")
            )
          }
          .toJSPromise
    window.fetch = fake
    body.andThen { case _ =>
      window.fetch = original
    }

  end use

end FakeServer
