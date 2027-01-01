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

import wvlet.lang.engine.SpooledResult
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.RuntimePlan

/** The cluster `c`, for tests that change one of its steps */
class DelegateCluster(c: LocalCluster) extends QueryCluster:
  def prepare(plan: RuntimePlan): ClusterPlan                      = c.prepare(plan)
  def run(plan: ClusterPlan, cancel: ClusterCancel): SpooledResult = c.run(plan, cancel)
  def options: ClusterOptions                                      = c.options
  def optimizer: OptimizerOptions                                  = c.optimizer
  def write(plan: ClusterPlan, write: ClusterWrite, cancel: ClusterCancel): Unit = c.write(
    plan,
    write,
    cancel
  )

end DelegateCluster

/** The cluster `c`, whose workers see the target of a write as `seen` changes it */
class OtherHosts(c: LocalCluster)(seen: WriteSink => WriteSink) extends DelegateCluster(c):
  override def write(plan: ClusterPlan, write: ClusterWrite, cancel: ClusterCancel): Unit = super
    .write(plan, ClusterWrite(seen(write.sink), write.commit), cancel)
