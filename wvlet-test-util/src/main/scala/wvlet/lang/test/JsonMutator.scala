package wvlet.lang.test

import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import scala.util.Random

/**
  * Changes the text of JSON files by whole values and keys, so that most of them still parse and
  * reach the checks of their reader. A few get a change of single characters too
  */
class JsonMutator(seeds: Seq[String], words: Seq[String] = Nil):
  private val roots: IndexedSeq[JSONValue] = seeds.map(JSON.parse).toIndexedSeq

  private def within(v: JSONValue): Seq[JSONValue] =
    v +: (
      v match
        case JSONObject(fields) =>
          fields.flatMap(f => within(f._2))
        case JSONArray(vs) =>
          vs.flatMap(within)
        case _ =>
          Nil
    )

  private val values: IndexedSeq[JSONValue] =
    (roots.flatMap(within) ++ words.map(JSONString(_)) ++ JsonMutator.oddValues).toIndexedSeq

  private val keys: IndexedSeq[String] = (
    roots
      .flatMap(within)
      .collect { case JSONObject(fields) =>
        fields.map(_._1)
      }
      .flatten
      .distinct ++ JsonMutator.oddTexts
  ).toIndexedSeq

  private def pick[A](xs: IndexedSeq[A])(using r: Random): A = xs(r.nextInt(xs.size))

  private def changed(v: JSONValue)(using r: Random): JSONValue =
    v match
      case JSONObject(fields) if fields.nonEmpty && r.nextInt(5) > 0 =>
        val i            = r.nextInt(fields.size)
        val (key, value) = fields(i)
        r.nextInt(12) match
          case 0 =>
            JSONObject(fields.patch(i, Nil, 1))
          case 1 =>
            JSONObject(fields :+ (pick(keys) -> pick(values)))
          case 2 =>
            JSONObject(fields.updated(i, pick(keys) -> value))
          case 3 =>
            JSONObject(fields :+ (key -> pick(values)))
          case _ =>
            JSONObject(fields.updated(i, key -> changed(value)))
      case JSONArray(vs) if vs.nonEmpty && r.nextInt(5) > 0 =>
        val i = r.nextInt(vs.size)
        r.nextInt(8) match
          case 0 =>
            JSONArray(vs.patch(i, Nil, 1))
          case 1 =>
            JSONArray(vs :+ vs(i))
          case _ =>
            JSONArray(vs.updated(i, changed(vs(i))))
      case JSONString(s) if s.nonEmpty && r.nextInt(3) == 0 =>
        JSONString(changedText(s))
      case _ =>
        pick(values)

  private def changedText(s: String)(using r: Random): String =
    val i = r.nextInt(s.length + 1)
    r.nextInt(4) match
      case 0 =>
        s.take(i)
      case 1 =>
        s.take(i) + s.drop(i + 1)
      case _ =>
        s.take(i) + pick(JsonMutator.oddTexts) + s.drop(i)

  /** One of the seeds with a few changes */
  def next(random: Random): String =
    given Random = random
    val json     = (0 to random.nextInt(3)).foldLeft(pick(roots))((v, _) => changed(v)).toJSON
    if random.nextInt(8) == 0 then
      changedText(json)
    else
      json

end JsonMutator

object JsonMutator:
  /** Texts that a reader of a name, path, size, or time may not expect */
  val oddTexts: IndexedSeq[String] = IndexedSeq(
    "",
    " ",
    "/",
    ".",
    "..",
    "*",
    ":",
    ",",
    "-",
    "-1",
    "0",
    "%",
    "\\",
    "'",
    "\"",
    "\u0000",
    "\n",
    "\u202e",
    "é",
    "\ud800",
    "$",
    "${",
    "${NO_SUCH_VARIABLE}",
    "http://",
    "s3://",
    "a b",
    "99999999999999999999",
    "1e999",
    "NaN",
    "null"
  )

  private val oddValues: Seq[JSONValue] =
    oddTexts.map(JSONString(_)) ++
      Seq(
        JSONNull(),
        JSONBoolean(true),
        JSONBoolean(false),
        JSONLong(0),
        JSONLong(-1),
        JSONLong(Int.MaxValue + 1L),
        JSONLong(Long.MaxValue),
        JSONLong(Long.MinValue),
        JSONDouble(0.5),
        JSONDouble(1e300),
        JSONArray(IndexedSeq.empty),
        JSONObject(Nil),
        JSONArray(IndexedSeq(JSONNull())),
        JSONObject(Seq("" -> JSONNull())),
        (1 to 200).foldLeft[JSONValue](JSONNull())((v, _) => JSONArray(IndexedSeq(v)))
      )

end JsonMutator
