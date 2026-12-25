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
package wvlet.lang.runner.access

import wvlet.lang.access.AccessControl
import wvlet.lang.access.AccessControlFactory
import wvlet.lang.access.AccessControlProvider
import wvlet.lang.access.FileAccessControlFactory
import wvlet.lang.api.StatusCode
import wvlet.uni.log.LogSupport

import java.util.ServiceConfigurationError
import java.util.ServiceLoader

/**
  * Access control factories: the built-in policy file, and those registered on the classpath
  * through [[AccessControlProvider]]
  */
object AccessControlRegistry extends LogSupport:

  /** The built-in factories followed by those discovered on the classpath, once */
  lazy val factories: Seq[AccessControlFactory] =
    val discovered = loadProviders().flatMap(_.factories)
    (FileAccessControlFactory +: discovered).foldLeft(List.empty[AccessControlFactory]) {
      (acc, f) =>
        if acc.exists(_.kind == f.kind) then
          acc
        else
          acc :+ f
    }

  private def loadProviders(): List[AccessControlProvider] =
    val loaders =
      Seq(
        Option(Thread.currentThread().getContextClassLoader),
        Option(classOf[AccessControlProvider].getClassLoader)
      ).flatten.distinct
    loaders
      .toList
      .flatMap { cl =>
        val it        = ServiceLoader.load(classOf[AccessControlProvider], cl).iterator()
        val providers = List.newBuilder[AccessControlProvider]
        var hasNext   = true
        while hasNext do
          try
            hasNext = it.hasNext
            if hasNext then
              providers += it.next()
          catch
            case e: ServiceConfigurationError =>
              warn(s"Skipping an access control module that failed to load: ${e.getMessage}")
        providers.result()
      }

  /**
    * The access control a policy location names: `<kind>:<location>` for a registered kind, or the
    * path of an access policy file. Fails when the policy can't be opened, so a server never starts
    * without the policy it was given
    */
  def load(spec: String): AccessControl =
    val (kind, location) =
      spec.split(":", 2) match
        case Array(k, rest) if factories.exists(_.kind == k) =>
          (k, rest)
        case _ =>
          (FileAccessControlFactory.kind, spec)
    factories
      .find(_.kind == kind)
      .getOrElse(
        throw StatusCode.INVALID_ARGUMENT.newException(s"Unknown access control kind: ${kind}")
      )
      .create(location)

end AccessControlRegistry
