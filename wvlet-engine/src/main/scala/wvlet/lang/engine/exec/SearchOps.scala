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
package wvlet.lang.engine.exec

import wvlet.lang.api.search.*
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*

/**
  * What a full-text search looks for
  *
  * @param query
  *   the query as written, or null, which matches nothing
  * @param fields
  *   the names of the searched columns in the query
  */
case class SearchSpec(query: String, fields: IndexedSeq[String], analyzer: TextAnalyzer):
  lazy val parsed: SearchQuery = SearchQuery.parse(Option(query).getOrElse(""), fields, analyzer)

  def display: String =
    val tokenizer =
      if analyzer == TextAnalyzer.default then
        ""
      else
        s", ${analyzer.name}"
    s"'${query}', ${fields.mkString(", ")}${tokenizer}"

/** The statistics of the rows that the copies of one [[SearchMatchOp]] read, on any thread */
class SearchStatisticsSum(spec: SearchSpec):
  private var sum = SearchStatistics.empty(spec.parsed)

  def add(s: SearchStatistics): Unit = synchronized {
    sum = sum + s
  }

  def result: SearchStatistics = synchronized {
    sum
  }

/**
  * The first half of a full-text search by scanning: the rows of `child` that match, at the columns
  * `keep`, each with what its score needs ([[SearchHits]]) as the last column. It adds the
  * statistics of all rows it reads to `statistics`, so copies of it may read the parts of a scan.
  * [[SearchScoreOp]] is the second half
  */
class SearchMatchOp(
    val child: Operator,
    val spec: SearchSpec,
    val texts: IndexedSeq[VExpr],
    val statistics: SearchStatisticsSum,
    val keep: Array[Int],
    val parallel: Boolean
) extends Operator:
  val schema: Schema = Schema(
    keep.toIndexedSeq.map(child.schema(_)) :+ Field(SearchHits.ColumnName, PType.Str)
  )

  override def children: Seq[Operator] = Seq(child)
  override protected def details       = s"(${spec.display})"

  /** The same search over another input with the same columns, adding to the same statistics */
  def withChild(c: Operator): SearchMatchOp = SearchMatchOp(
    c,
    spec,
    texts,
    statistics,
    keep,
    parallel
  )

  private val postings = ScannedPostings(spec.parsed)

  protected def nextBatch(): Batch =
    // Without a word to find, no row is worth reading
    if spec.parsed.root.isEmpty then
      return null
    var out: Batch = null
    var in         = child.next()
    while in != null && out == null do
      out = matches(in)
      if out == null then
        in = child.next()
    out

  private def matches(in: Batch): Batch =
    val vecs = texts.map(_.eval(in)).toArray
    postings.clear()
    var i      = 0
    val textOf =
      (field: Int) =>
        if vecs(field).isNull(i) then
          null
        else
          vecs(field).get(i).asInstanceOf[String]
    while i < in.size do
      postings.add(textOf)
      i += 1
    val matcher = SearchMatcher(spec.parsed, postings)
    statistics.add(matcher.statistics)
    val rows = Array.newBuilder[Int]
    val hits = Array.newBuilder[String]
    while matcher.next() do
      rows += matcher.row
      hits += SearchHits.encode(matcher, spec.parsed.phrases.size)
    val found = rows.result()
    if found.isEmpty then
      null
    else
      // Gathered, so that a few matches don't hold the memory of their scanned batch
      val columns = keep.map(in.column(_).gather(found, found.length))
      Batch(columns :+ StrVec(hits.result(), null), found.length)

end SearchMatchOp

/**
  * The second half of a full-text search: reads all rows of `child` (a [[SearchMatchOp]], or one
  * running as morsels), and then replaces their hits with their BM25 scores, as only then the
  * statistics are complete. With `top`, only rows that can be among the `top` best scores are
  * returned: those that score at least as high as the `top`-th
  */
class SearchScoreOp(
    val child: Operator,
    val spec: SearchSpec,
    val statistics: SearchStatisticsSum,
    val schema: Schema,
    val top: Option[Long]
) extends Operator:
  override def children: Seq[Operator] = Seq(child)
  override protected def details       = top.map(k => s"(top=${k})").getOrElse("")

  def withChild(c: Operator): SearchScoreOp = SearchScoreOp(c, spec, statistics, schema, top)

  private val memory                  = MemoryContext.current.child()
  private var result: Iterator[Batch] = null

  protected def nextBatch(): Batch =
    if result == null then
      result = scoreAll()
    if result.hasNext then
      result.next()
    else
      result = Iterator.empty
      memory.release()
      null

  private def scoreAll(): Iterator[Batch] =
    val rows   = memory.materialize(child)
    val bm25   = Bm25(statistics.result)
    val hits   = rows.column(rows.numColumns - 1)
    val scores = new Array[Double](rows.size)
    var i      = 0
    while i < scores.length do
      scores(i) = SearchHits.score(hits.get(i).asInstanceOf[String], bm25)
      i += 1
    val columns = rows.columns.init
    val best    = top.filter(k => k > 0 && k < rows.size).map(k => bestRows(scores, k.toInt))
    val size    = best.map(_.length).getOrElse(rows.size)
    Iterator
      .range(0, size, Batch.DefaultSize)
      .map { from =>
        val n     = math.min(Batch.DefaultSize, size - from)
        val index =
          best match
            case Some(b) =>
              java.util.Arrays.copyOfRange(b, from, from + n)
            case None =>
              Array.range(from, from + n)
        Batch(columns.map(_.gather(index, n)) :+ DoubleVec(index.map(scores(_)), null), n)
      }

  /** The rows, in order, that score at least as high as the k-th best one */
  private def bestRows(scores: Array[Double], k: Int): Array[Int] =
    val sorted = scores.clone()
    java.util.Arrays.sort(sorted)
    val bound = sorted(sorted.length - k)
    scores.indices.filter(scores(_) >= bound).toArray

end SearchScoreOp

/**
  * What the score of a matching row needs, as a string: a hidden column can then be of a type that
  * every operator handles. It holds the row's length, and then the id and the frequency of each
  * phrase in it, each number as two chars of 15 and one of 1 bit below the surrogates
  */
private[engine] object SearchHits:
  /** The name of the hidden column */
  val ColumnName: String = "__search_hits"

  private final val CharsPerInt = 3
  private final val Mask        = 0x7fff

  def encode(matcher: SearchMatcher, phrases: Int): String =
    val b = StringBuilder(CharsPerInt * 3)
    var i = 0
    append(b, matcher.length)
    while i < phrases do
      val n = matcher.frequency(i)
      if n > 0 then
        append(b, i)
        append(b, n)
      i += 1
    b.result()

  /** The score of a row, as [[SearchMatcher.score]] computes it */
  def score(hits: String, bm25: Bm25): Double =
    val length = read(hits, 0)
    var sum    = 0.0
    var at     = CharsPerInt
    while at < hits.length do
      sum += bm25.score(read(hits, at), read(hits, at + CharsPerInt), length)
      at += 2 * CharsPerInt
    sum

  private def append(b: StringBuilder, n: Int): Unit = b
    .append((n & Mask).toChar)
    .append(((n >>> 15) & Mask).toChar)
    .append((n >>> 30).toChar)

  private def read(s: String, at: Int): Int =
    s.charAt(at) | (s.charAt(at + 1) << 15) | (s.charAt(at + 2) << 30)

end SearchHits
