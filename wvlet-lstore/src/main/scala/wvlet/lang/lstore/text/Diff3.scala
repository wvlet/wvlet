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
package wvlet.lang.lstore.text

import scala.collection.mutable

/**
  * The three-way line merge of `git merge-file --diff3`: each side is diffed against the base
  * ([[LineDiff]]), and changes of the two sides that overlap or touch the same base lines form one
  * region. A region changed by one side takes that side; changed identically by both, that change;
  * otherwise it is a conflict, written between git's markers with the base's lines in the middle
  */
object Diff3:
  /** The merged text, and the number of conflicts in it */
  case class Result(text: String, conflicts: Int):
    def isClean: Boolean = conflicts == 0

  /** The marker labels: `<<<<<<< ours`, `||||||| base`, `>>>>>>> theirs` */
  case class Labels(ours: String = "ours", base: String = "base", theirs: String = "theirs")

  /** Merges the text `ours` and `theirs`, both changed from `base` */
  def merge(base: String, ours: String, theirs: String, labels: Labels = Labels()): Result =
    val b = TextLines.split(base)
    val o = TextLines.split(ours)
    val t = TextLines.split(theirs)
    // Markers end as the file's lines do, so a CRLF file keeps CRLF markers
    val eol =
      if (o ++ t ++ b).headOption.exists(_.endsWith("\r\n")) then
        "\r\n"
      else
        "\n"
    val out       = StringBuilder()
    var conflicts = 0
    var pos       = 0
    regions(b, o, t).foreach { r =>
      (pos until r.start).foreach(i => out ++= b(i))
      r.merged match
        case Some(lines) =>
          lines.foreach(out ++= _)
        case None =>
          conflicts += 1
          def section(lines: Seq[String]): Unit =
            lines.foreach(out ++= _)
            if lines.lastOption.exists(!_.endsWith("\n")) then
              out ++= eol
          out ++= s"<<<<<<< ${labels.ours}${eol}"
          section(r.ours)
          out ++= s"||||||| ${labels.base}${eol}"
          section(r.base)
          out ++= s"=======${eol}"
          section(r.theirs)
          out ++= s">>>>>>> ${labels.theirs}${eol}"
      pos = r.end
    }
    (pos until b.length).foreach(i => out ++= b(i))
    Result(out.result(), conflicts)

  end merge

  /**
    * A region of base lines `[start, end)` that either side changed: each side's lines for it, and
    * the merged lines when the sides don't conflict
    */
  case class Region(
      start: Int,
      end: Int,
      base: IndexedSeq[String],
      ours: IndexedSeq[String],
      theirs: IndexedSeq[String],
      oursChanged: Boolean,
      theirsChanged: Boolean
  ):
    /** The lines this region merges to, None for a conflict */
    def merged: Option[IndexedSeq[String]] =
      if !theirsChanged || ours == theirs then
        Some(ours)
      else if !oursChanged then
        Some(theirs)
      else
        None

  /** The changed regions of a three-way merge, in base order */
  def regions(
      base: IndexedSeq[String],
      ours: IndexedSeq[String],
      theirs: IndexedSeq[String]
  ): Seq[Region] =
    val hunks = (
      LineDiff.diff(base, ours).map(h => (h, true)) ++
        LineDiff.diff(base, theirs).map(h => (h, false))
    ).sortBy((h, _) => (h.aStart, h.aEnd))
    val out = Seq.newBuilder[Region]
    var i   = 0
    while i < hunks.length do
      val group = mutable.ArrayBuffer(hunks(i))
      var end   = hunks(i)._1.aEnd
      i += 1
      // A hunk that starts where the region ends touches it, and joins it, as in git
      while i < hunks.length && hunks(i)._1.aStart <= end do
        group += hunks(i)
        end = end.max(hunks(i)._1.aEnd)
        i += 1
      val start = group.head._1.aStart
      def side(lines: IndexedSeq[String], isOurs: Boolean): IndexedSeq[String] =
        val b   = IndexedSeq.newBuilder[String]
        var pos = start
        group
          .collect {
            case (h, o) if o == isOurs =>
              h
          }
          .foreach { h =>
            b ++= base.slice(pos, h.aStart)
            b ++= lines.slice(h.bStart, h.bEnd)
            pos = h.aEnd
          }
        b ++= base.slice(pos, end)
        b.result()
      out +=
        Region(
          start,
          end,
          base.slice(start, end),
          side(ours, true),
          side(theirs, false),
          group.exists(_._2),
          group.exists(!_._2)
        )
    end while
    out.result()

  end regions

end Diff3
