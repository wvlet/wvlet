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

import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri

/** The record of a server's query `serverQuery`, which runs as the durable query `query` */
final case class ServerRecord(serverQuery: String, query: String)

/**
  * What servers keep of the durable queries they run, beside the exchanges of `root`, so that a
  * server that restarts gives the rows to who asked for them: one object per query under
  * `_server/<server's query id>/<query>`. The bytes are the server's own. A server looks up only
  * the queries it knows, as others may share the location
  */
final class ServerRecords(store: ObjectStore, root: ObjectUri):
  private def folder(serverQuery: String): ObjectUri =
    ExchangePaths.requireSegment(serverQuery, "A server's query id")
    ExchangePaths.under(root, s"${ServerRecords.Folder}/${serverQuery}/")

  private def uriOf(r: ServerRecord): ObjectUri =
    ExchangePaths.requireSegment(r.query, "A query id")
    ExchangePaths.under(folder(r.serverQuery), r.query)

  /** Keep `bytes` for `r`, in place of the record of an earlier run of the server's query */
  def put(r: ServerRecord, bytes: Array[Byte]): Unit =
    store.put(uriOf(r), bytes)
    of(r.serverQuery).filter(_ != r).foreach(delete)

  /** The runs recorded for a query of the server: more than one if the server died in [[put]] */
  def of(serverQuery: String): Seq[ServerRecord] = list(folder(serverQuery)).map(_._1)

  def get(r: ServerRecord): Array[Byte] = store.get(uriOf(r))

  def delete(r: ServerRecord): Unit = store.delete(uriOf(r))

  /** The records of all servers, each with its object */
  def all(): Seq[(ServerRecord, ObjectInfo)] = list(
    ExchangePaths.under(root, s"${ServerRecords.Folder}/")
  )

  /** Whether a server keeps the durable query `query` */
  def isRecorded(query: String): Boolean = all().exists(_._1.query == query)

  private def list(folder: ObjectUri): Seq[(ServerRecord, ObjectInfo)] = store
    .list(folder, recursive = true)
    .filterNot(_.isDirectory)
    .flatMap { o =>
      o.uri.key.split('/').takeRight(2) match
        case Array(serverQuery, query) =>
          Some(ServerRecord(serverQuery, query) -> o)
        case _ =>
          None
    }

end ServerRecords

object ServerRecords:
  private final val Folder = "_server"
