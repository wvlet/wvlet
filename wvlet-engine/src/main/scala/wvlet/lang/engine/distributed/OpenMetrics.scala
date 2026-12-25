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

/** Builds a scrape answer in the OpenMetrics text format, which Prometheus reads */
final class OpenMetrics:
  private val out = StringBuilder()

  /** A value that goes up and down, one sample per label set */
  def gauge(name: String, help: String)(samples: (Seq[(String, String)], Double)*): this.type =
    family(name, "gauge", help, name, samples)

  /** A value that only grows while the process runs; `_total` is added to the name */
  def counter(name: String, help: String)(samples: (Seq[(String, String)], Double)*): this.type =
    family(name, "counter", help, s"${name}_total", samples)

  private def family(
      name: String,
      kind: String,
      help: String,
      sample: String,
      samples: Seq[(Seq[(String, String)], Double)]
  ): this.type =
    out ++= s"# TYPE ${name} ${kind}\n# HELP ${name} ${OpenMetrics.escape(help)}\n"
    samples.foreach { (labels, v) =>
      out ++= sample
      if labels.nonEmpty then
        out ++= labels.map((k, x) => s"${k}=\"${OpenMetrics.escape(x)}\"").mkString("{", ",", "}")
      out ++= s" ${OpenMetrics.number(v)}\n"
    }
    this

  def result: String = s"${out}# EOF\n"

end OpenMetrics

object OpenMetrics:
  val ContentType: String = "application/openmetrics-text; version=1.0.0; charset=utf-8"

  private def escape(s: String): String = s
    .replace("\\", "\\\\")
    .replace("\"", "\\\"")
    .replace("\n", "\\n")

  // Whole numbers without an exponent, the same on every platform
  private def number(v: Double): String =
    if v == v.toLong.toDouble then
      v.toLong.toString
    else
      v.toString
