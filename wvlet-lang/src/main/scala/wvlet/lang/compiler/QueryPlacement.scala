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
package wvlet.lang.compiler

/**
  * Where the queries of a session on the in-process wvlet engine run when its process has a cluster
  * (`use device cluster`, `clusterMode` of `wvlet server start`): chosen for each query by its
  * input size, on this process, or on the cluster
  */
enum QueryPlacement:
  case Auto
  case Local
  case Cluster

  /** The name users write */
  def label: String = toString.toLowerCase

object QueryPlacement:
  def of(name: String): Option[QueryPlacement] = values.find(_.label == name.trim.toLowerCase)
