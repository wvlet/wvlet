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
package wvlet.lang.engine.catalog.hosted

import wvlet.uni.json.JSON.*

/** The table metadata of a fake catalog, and how commits change it (as in the tests of uni) */
object FakeTableMetadata:

  def get(o: JSONObject, key: String): Option[JSONValue] = o.get(key)

  def num(o: JSONObject, key: String): Option[Long] = o
    .get(key)
    .collect { case n: JSONNumber =>
      n.toString.toLong
    }

  def str(o: JSONObject, key: String): Option[String] = o
    .get(key)
    .collect { case JSONString(s) =>
      s
    }

  def objects(o: JSONObject, key: String): IndexedSeq[JSONObject] =
    o.get(key) match
      case Some(JSONArray(vs)) =>
        vs.collect { case x: JSONObject =>
          x
        }
      case _ =>
        IndexedSeq.empty

  def set(o: JSONObject, kvs: (String, JSONValue)*): JSONObject =
    val keys = kvs.map(_._1).toSet
    JSONObject(o.v.filterNot(kv => keys.contains(kv._1)) ++ kvs)

  def stringMap(o: JSONObject, key: String): Map[String, String] =
    o.get(key) match
      case Some(m: JSONObject) =>
        m.v
          .collect { case (k, JSONString(s)) =>
            k -> s
          }
          .toMap
      case _ =>
        Map.empty

  private def strings(m: Map[String, String]): JSONObject = JSONObject(
    m.toSeq.sortBy(_._1).map((k, v) => k -> JSONString(v))
  )

  /** The highest field ID in a schema or type, nested fields included */
  def maxFieldId(v: JSONValue): Long =
    v match
      case o: JSONObject =>
        (
          num(o, "id").toSeq ++ num(o, "element-id") ++ num(o, "key-id") ++ num(o, "value-id") ++
            o.v.map(kv => maxFieldId(kv._2))
        ).maxOption.getOrElse(0L)
      case JSONArray(vs) =>
        vs.map(maxFieldId).maxOption.getOrElse(0L)
      case _ =>
        0L

  /** The metadata of a table a create-table request makes */
  def create(request: JSONObject, location: String, uuid: String): JSONObject =
    val props   = stringMap(request, "properties")
    val version = props.get("format-version").map(_.toLong).getOrElse(2L)
    val schema  =
      request
        .get("schema")
        .collect { case o: JSONObject =>
          set(o, "schema-id" -> JSONLong(0))
        }
        .get
    val spec = request
      .get("partition-spec")
      .collect { case o: JSONObject =>
        set(o, "spec-id" -> JSONLong(0))
      }
      .getOrElse(JSONObject(Seq("spec-id" -> JSONLong(0), "fields" -> JSONArray(IndexedSeq.empty))))
    JSONObject(
      Seq(
        "format-version"        -> JSONLong(version),
        "table-uuid"            -> JSONString(uuid),
        "location"              -> JSONString(location),
        "last-sequence-number"  -> JSONLong(0),
        "last-updated-ms"       -> JSONLong(System.currentTimeMillis()),
        "last-column-id"        -> JSONLong(maxFieldId(schema)),
        "current-schema-id"     -> JSONLong(0),
        "schemas"               -> JSONArray(IndexedSeq(schema)),
        "default-spec-id"       -> JSONLong(0),
        "partition-specs"       -> JSONArray(IndexedSeq(spec)),
        "last-partition-id"     -> JSONLong(lastPartitionId(spec, 999)),
        "default-sort-order-id" -> JSONLong(0),
        "sort-orders"           ->
          JSONArray(
            IndexedSeq(
              JSONObject(Seq("order-id" -> JSONLong(0), "fields" -> JSONArray(IndexedSeq.empty)))
            )
          ),
        "properties"   -> strings(props - "format-version"),
        "refs"         -> JSONObject(Seq.empty),
        "snapshots"    -> JSONArray(IndexedSeq.empty),
        "snapshot-log" -> JSONArray(IndexedSeq.empty),
        "metadata-log" -> JSONArray(IndexedSeq.empty)
      ) ++ Option.when(version >= 3)("next-row-id" -> JSONLong(0))
    )

  end create

  private def lastPartitionId(spec: JSONObject, current: Long): Long =
    (objects(spec, "fields").flatMap(num(_, "field-id")) :+ current).max

  private def refSnapshot(m: JSONObject, ref: String): Option[Long] =
    m.get("refs") match
      case Some(rs: JSONObject) =>
        rs.get(ref)
          .collect { case r: JSONObject =>
            r
          }
          .flatMap(num(_, "snapshot-id"))
      case _ =>
        None

  /** The first requirement `m` (none for a table that doesn't exist) fails, if any */
  def failedRequirement(m: Option[JSONObject], reqs: Seq[JSONObject]): Option[String] = reqs
    .find { r =>
      val tpe = str(r, "type").getOrElse("")
      (tpe, m) match
        case ("assert-create", t) =>
          t.isDefined
        case (_, None) =>
          true
        case ("assert-table-uuid", Some(t)) =>
          str(t, "table-uuid") != str(r, "uuid")
        case ("assert-ref-snapshot-id", Some(t)) =>
          refSnapshot(t, str(r, "ref").getOrElse("")) != num(r, "snapshot-id")
        case ("assert-current-schema-id", Some(t)) =>
          num(t, "current-schema-id") != num(r, "current-schema-id")
        case ("assert-last-assigned-field-id", Some(t)) =>
          num(t, "last-column-id") != num(r, "last-assigned-field-id")
        case ("assert-default-spec-id", Some(t)) =>
          num(t, "default-spec-id") != num(r, "default-spec-id")
        case ("assert-last-assigned-partition-id", Some(t)) =>
          num(t, "last-partition-id") != num(r, "last-assigned-partition-id")
        case ("assert-default-sort-order-id", Some(t)) =>
          num(t, "default-sort-order-id") != num(r, "default-sort-order-id")
        case (other, _) =>
          throw IllegalArgumentException(s"Unknown requirement ${other}")
    }
    .map(r => str(r, "type").getOrElse(""))

  /** Applies commit updates to `m`, failing on an invalid one as a server would (HTTP 400) */
  def applyUpdates(base: JSONObject, updates: Seq[JSONObject], now: Long): JSONObject =
    var m                                                                 = base
    var lastSchema                                                        = Option.empty[Long]
    var lastSpec                                                          = Option.empty[Long]
    var lastOrder                                                         = Option.empty[Long]
    def resolve(id: Option[Long], last: Option[Long], what: String): Long =
      id match
        case Some(-1L) =>
          last.getOrElse(throw IllegalArgumentException(s"No ${what} was added"))
        case Some(v) =>
          v
        case None =>
          throw IllegalArgumentException(s"No ${what} id")
    updates.foreach { u =>
      str(u, "action").getOrElse("") match
        case "assign-uuid" =>
          m = set(m, "table-uuid" -> u.get("uuid").get)
        case "upgrade-format-version" =>
          val v = num(u, "format-version").get
          if num(m, "format-version").exists(_ > v) then
            throw IllegalArgumentException("Can't downgrade the format version")
          m = set(m, "format-version" -> JSONLong(v))
          if v >= 3 && m.get("next-row-id").isEmpty then
            m = set(m, "next-row-id" -> JSONLong(0))
        case "add-schema" =>
          val s  = u.get("schema").get.asInstanceOf[JSONObject]
          val id = num(s, "schema-id").get
          if objects(m, "schemas").exists(x => num(x, "schema-id").contains(id)) then
            throw IllegalArgumentException(s"Schema ${id} exists")
          m = set(
            m,
            "schemas"        -> JSONArray(objects(m, "schemas") :+ s),
            "last-column-id" ->
              JSONLong(
                Seq(
                  num(m, "last-column-id").getOrElse(0L),
                  maxFieldId(s),
                  num(u, "last-column-id").getOrElse(0L)
                ).max
              )
          )
          lastSchema = Some(id)
        case "set-current-schema" =>
          val id = resolve(num(u, "schema-id"), lastSchema, "schema")
          if !objects(m, "schemas").exists(x => num(x, "schema-id").contains(id)) then
            throw IllegalArgumentException(s"No schema ${id}")
          m = set(m, "current-schema-id" -> JSONLong(id))
        case "add-spec" =>
          val s  = u.get("spec").get.asInstanceOf[JSONObject]
          val id = num(s, "spec-id").getOrElse(0L)
          m = set(
            m,
            "partition-specs" ->
              JSONArray(objects(m, "partition-specs") :+ set(s, "spec-id" -> JSONLong(id))),
            "last-partition-id" ->
              JSONLong(lastPartitionId(s, num(m, "last-partition-id").getOrElse(999L)))
          )
          lastSpec = Some(id)
        case "set-default-spec" =>
          m = set(m, "default-spec-id" -> JSONLong(resolve(num(u, "spec-id"), lastSpec, "spec")))
        case "add-sort-order" =>
          val o  = u.get("sort-order").get.asInstanceOf[JSONObject]
          val id = num(o, "order-id").getOrElse(0L)
          m = set(m, "sort-orders" -> JSONArray(objects(m, "sort-orders") :+ o))
          lastOrder = Some(id)
        case "set-default-sort-order" =>
          m = set(
            m,
            "default-sort-order-id" ->
              JSONLong(resolve(num(u, "sort-order-id"), lastOrder, "sort order"))
          )
        case "set-location" =>
          m = set(m, "location" -> u.get("location").get)
        case "set-properties" =>
          m = set(m, "properties" -> strings(stringMap(m, "properties") ++ stringMap(u, "updates")))
        case "remove-properties" =>
          val removed =
            u.get("removals") match
              case Some(JSONArray(vs)) =>
                vs.collect { case JSONString(s) =>
                    s
                  }
                  .toSet
              case _ =>
                Set.empty[String]
          m = set(m, "properties" -> strings(stringMap(m, "properties") -- removed))
        case "add-snapshot" =>
          val s    = u.get("snapshot").get.asInstanceOf[JSONObject]
          val seq  = num(s, "sequence-number").getOrElse(0L)
          val last = num(m, "last-sequence-number").getOrElse(0L)
          if num(m, "format-version").exists(_ >= 2) && seq <= last then
            throw IllegalArgumentException(
              s"Sequence number ${seq} of the new snapshot is not above the last one, ${last}"
            )
          val rowIds =
            if num(m, "format-version").exists(_ >= 3) then
              val next = num(m, "next-row-id").getOrElse(0L)
              if num(s, "first-row-id").exists(_ < next) then
                throw IllegalArgumentException("first-row-id is below next-row-id")
              Seq("next-row-id" -> JSONLong(next + num(s, "added-rows").getOrElse(0L)))
            else
              Seq.empty
          m = set(
            m,
            Seq(
              "snapshots"            -> JSONArray(objects(m, "snapshots") :+ s),
              "last-sequence-number" -> JSONLong(math.max(seq, last))
            ) ++ rowIds*
          )
        case "set-snapshot-ref" =>
          val name = str(u, "ref-name").get
          val id   = num(u, "snapshot-id").get
          if !objects(m, "snapshots").exists(s => num(s, "snapshot-id").contains(id)) then
            throw IllegalArgumentException(s"No snapshot ${id}")
          val ref  = JSONObject(u.v.filterNot(kv => kv._1 == "action" || kv._1 == "ref-name"))
          val refs =
            m.get("refs") match
              case Some(JSONObject(rs)) =>
                rs.filterNot(_._1 == name)
              case _ =>
                Seq.empty
          m = set(m, "refs" -> JSONObject(refs :+ (name -> ref)))
          if name == "main" then
            m = set(
              m,
              "current-snapshot-id" -> JSONLong(id),
              "snapshot-log"        ->
                JSONArray(
                  objects(m, "snapshot-log") :+
                    JSONObject(Seq("timestamp-ms" -> JSONLong(now), "snapshot-id" -> JSONLong(id)))
                )
            )
        case "remove-snapshot-ref" =>
          val name = str(u, "ref-name").get
          val refs =
            m.get("refs") match
              case Some(JSONObject(rs)) =>
                rs.filterNot(_._1 == name)
              case _ =>
                Seq.empty
          m = set(m, "refs" -> JSONObject(refs))
        case "remove-snapshots" =>
          val ids =
            u.get("snapshot-ids") match
              case Some(JSONArray(vs)) =>
                vs.collect { case n: JSONNumber =>
                    n.toString.toLong
                  }
                  .toSet
              case _ =>
                Set.empty[Long]
          if refSnapshot(m, "main").exists(ids.contains) then
            throw IllegalArgumentException("Can't remove the current snapshot")
          m = set(
            m,
            "snapshots" ->
              JSONArray(
                objects(m, "snapshots").filterNot(s => num(s, "snapshot-id").exists(ids.contains))
              ),
            "snapshot-log" ->
              JSONArray(
                objects(m, "snapshot-log").filterNot(s =>
                  num(s, "snapshot-id").exists(ids.contains)
                )
              )
          )
        case other =>
          throw IllegalArgumentException(s"Unknown update ${other}")
    }
    set(m, "last-updated-ms" -> JSONLong(now))

  end applyUpdates

end FakeTableMetadata
