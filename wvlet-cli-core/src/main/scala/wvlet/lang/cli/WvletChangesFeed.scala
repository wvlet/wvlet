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
package wvlet.lang.cli

import wvlet.lang.engine.catalog.lstore.LogWarehouse

/**
  * The subscription side of `wvlet changes --subscription s [--follow]`: one open catalog of the
  * database, which each poll catches up by reading the next log batches by name, never listing
  */
class WvletChangesFeed(
    database: String,
    table: String,
    subscription: String,
    profile: Option[String]
):
  private val root = database.stripSuffix("/")
  private val w    =
    new LogWarehouse(root, LogWarehouse.open(root, WvletCatalogCompactCommand.options(profile)))

  /**
    * The subscription's version and the latest version, when a version between them changes the
    * table
    */
  def pending(): Option[(Long, Long)] = w.subscriptionPending(subscription, table)

  /** Moves the subscription to `version`, after its changes up to there are written */
  def advance(version: Long): Unit = w.advanceSubscription(subscription, version)

object WvletChangesFeed:
  /** How long `--follow` waits between polls of the log tail when nothing changed */
  val PollIntervalMillis: Long = 1000L
