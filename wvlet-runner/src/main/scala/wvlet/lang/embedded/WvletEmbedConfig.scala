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
package wvlet.lang.embedded

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Profile
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import scala.jdk.CollectionConverters.*

/**
  * Options of [[WvletEmbed.open]]
  *
  * @param baseDir
  *   the folder that relative file paths in queries resolve against
  * @param database
  *   the L-Store database to open: a folder, relative to `baseDir`, or an `s3://`, `gs://`, or
  *   `az://` URI. It is created if missing, and it is the current database, as after `create
  *   database '<path>' if not exists` and `use`. Without it, tables live in memory
  * @param profile
  *   a profile whose connectors queries can reach
  * @param history
  *   whether queries are recorded in the user's query history, `history` in the Wvlet home folder
  * @param client
  *   the name of the program or binding in the query history
  */
case class WvletEmbedConfig(
    baseDir: String = ".",
    database: Option[String] = None,
    profile: Option[Profile] = None,
    history: Boolean = true,
    client: String = WvletEmbedConfig.DefaultClient
):
  def withBaseDir(baseDir: String): WvletEmbedConfig   = copy(baseDir = baseDir)
  def withDatabase(database: String): WvletEmbedConfig = copy(database = Some(database))
  def noDatabase(): WvletEmbedConfig                   = copy(database = None)
  def withProfile(profile: Profile): WvletEmbedConfig  = copy(profile = Some(profile))

  /**
    * Use the profile named `name` of `~/.wvlet/profiles.json`
    *
    * @throws WvletLangException
    *   INVALID_ARGUMENT when there is none
    */
  def withProfile(name: String): WvletEmbedConfig     = withProfile(Profile.requireProfile(name))
  def noProfile(): WvletEmbedConfig                   = copy(profile = None)
  def withHistory(history: Boolean): WvletEmbedConfig = copy(history = history)
  def withClient(client: String): WvletEmbedConfig    = copy(client = client)

object WvletEmbedConfig:
  private[lang] val DefaultClient = "embedded"

  /** The default options, to change with the `with` methods, e.g. from Java */
  def defaults(): WvletEmbedConfig = WvletEmbedConfig()

  /**
    * The options in a JSON object such as `{"baseDir":"data","database":"mydb","profile":"prod"}`,
    * where `profile` is a name; blank text gives the defaults. The bindings pass this
    *
    * @throws WvletLangException
    *   INVALID_ARGUMENT for an unknown option or a value of another type
    */
  def fromJson(json: String): WvletEmbedConfig =
    OptionsJson
      .fields(json, "open", Seq("baseDir", "database", "profile", "history", "client"))
      .foldLeft(WvletEmbedConfig()) { case (c, (key, value)) =>
        def s = OptionsJson.string(key, value)
        key match
          case "baseDir" =>
            c.withBaseDir(s)
          case "database" =>
            c.withDatabase(s)
          case "history" =>
            c.withHistory(OptionsJson.boolean(key, value))
          case "client" =>
            c.withClient(s)
          case _ =>
            c.withProfile(s)
      }

end WvletEmbedConfig

/**
  * Options of [[WvletEmbed.query]], [[WvletEmbed.openQuery]], and [[WvletEmbed.queryArrow]]
  *
  * @param params
  *   the values of the `?` parameters of the text, in order: strings, numbers, booleans, dates,
  *   times, timestamps (`java.time` and `java.sql`), [[TypedParameter]]s, and `null`
  * @param language
  *   the language of the text
  * @param maxRows
  *   the most rows to return, when positive
  * @param stream
  *   whether [[WvletEmbed.openQuery]] returns once the first rows are ready
  */
case class WvletQueryOptions(
    params: Seq[Any] = Nil,
    language: QueryLanguage = QueryLanguage.Wvlet,
    maxRows: Int = 0,
    stream: Boolean = false
):
  def withParams(params: Seq[Any]): WvletQueryOptions          = copy(params = params)
  def withParams(params: java.util.List[?]): WvletQueryOptions = withParams(params.asScala.toSeq)
  def noParams(): WvletQueryOptions                            = copy(params = Nil)
  def withLanguage(language: QueryLanguage): WvletQueryOptions = copy(language = language)
  def withMaxRows(maxRows: Int): WvletQueryOptions             = copy(maxRows = maxRows)
  def withStream(stream: Boolean): WvletQueryOptions           = copy(stream = stream)

object WvletQueryOptions:
  /** The default options, to change with the `with` methods, e.g. from Java */
  def defaults(): WvletQueryOptions = WvletQueryOptions()

  /**
    * The options in a JSON object such as `{"params":[1,"a",null],"language":"sql"}`; blank text
    * gives the defaults. A date, a time, a timestamp, or a decimal is an object such as
    * `{"type":"date","value":"2026-01-31"}` ([[TypedParameter]]). The bindings pass this
    *
    * @throws WvletLangException
    *   INVALID_ARGUMENT for an unknown option or a value of another type
    */
  def fromJson(json: String): WvletQueryOptions =
    OptionsJson
      .fields(json, "query", Seq("params", "language"))
      .foldLeft(WvletQueryOptions()) { case (o, (key, value)) =>
        (key, value) match
          case ("params", a: JSONArray) =>
            o.withParams(parametersOf(a))
          case ("params", _) =>
            throw OptionsJson.invalid("params must be an array")
          case _ =>
            o.withLanguage(QueryLanguage.ofRequest(Some(OptionsJson.string(key, value))))
      }

  /** The values in the `params` of a request, as [[fromJson]] reads them */
  private[lang] def parametersOf(params: JSONArray): Seq[Any] = params
    .v
    .zipWithIndex
    .map((v, i) => parameter(v, i + 1))

  private def parameter(v: JSONValue, index: Int): Any =
    v match
      case _: JSONNull =>
        null
      case s: JSONString =>
        s.v
      case b: JSONBoolean =>
        b.v
      case n: JSONLong =>
        n.v
      case d: JSONDouble =>
        d.v
      case o: JSONObject =>
        val m = o.v.toMap
        (m.get("type"), m.get("value")) match
          case (Some(t: JSONString), Some(s: JSONString)) if m.size == 2 =>
            TypedParameter(t.v, s.v)
          case _ =>
            throw OptionsJson.invalid(
              s"""Parameter ${index} must have a type and a value: {"type":"date","value":"2026-01-31"}"""
            )
      case _ =>
        throw OptionsJson.invalid(
          s"Parameter ${index} must be a string, a number, a boolean, or null, not an array"
        )

end WvletQueryOptions

/** Reads the JSON objects of options that the bindings pass */
private object OptionsJson:
  def invalid(message: String): WvletLangException = StatusCode
    .INVALID_ARGUMENT
    .newException(message)

  /** The options of `json` that are set. An unknown name fails, as ignoring it could lose data */
  def fields(json: String, what: String, names: Seq[String]): Seq[(String, JSONValue)] =
    if json.isBlank then
      Nil
    else
      val parsed =
        try
          JSON.parse(json)
        catch
          case e: Exception =>
            throw invalid(s"The ${what} options are not valid JSON: ${e.getMessage}")
      parsed match
        case o: JSONObject =>
          o.v
            .map(_._1)
            .find(!names.contains(_))
            .foreach(k =>
              throw invalid(s"Unknown ${what} option '${k}': use ${names.mkString(", ")}")
            )
          o.v.filterNot(_._2.isInstanceOf[JSONNull])
        case _ =>
          throw invalid(s"The ${what} options must be a JSON object")

  def boolean(key: String, value: JSONValue): Boolean =
    value match
      case b: JSONBoolean =>
        b.v
      case _ =>
        throw invalid(s"${key} must be true or false")

  def string(key: String, value: JSONValue): String =
    value match
      case s: JSONString =>
        s.v
      case _ =>
        throw invalid(s"${key} must be a string")

end OptionsJson
