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
package wvlet.lang.oltp.sim

/**
  * `Epoch.step` of `formal/WvletFormal/Oltp/Epoch.lean`, transcribed for majority quorums, with the
  * ghost state the proofs use (`acc`, `acked`). Entries are numbers, as in the model, and a node is
  * the number of its disk. The simulator replays every step the code takes here and compares.
  *
  * [[lateSeal]] is the one step the Lean model leaves out: a seal that reaches a node after its
  * epoch's writer recovered. The model's `sealNode` doesn't apply then, but a real node can't tell
  * and raises its promise, which only makes it reject more.
  */
case class EpochModel(
    next: Long,
    latest: Long,
    members: Vector[Int],
    cfg: Map[Long, Vector[Int]],
    nodes: Map[Int, EpochModel.Node],
    wlog: Map[Long, Vector[Int]],
    base: Map[Long, Vector[Int]],
    replies: Map[Long, Vector[EpochModel.Reply]],
    acked: Vector[(Long, Vector[Int])]
):
  import EpochModel.*

  def isQuorum(of: Vector[Int], m: Seq[Int]): Boolean = of.size < 2 * of.count(m.contains)

  def node(i: Int): Node = nodes.getOrElse(i, Node(0, 0, Vector.empty, Vector.empty))

  private def upd(i: Int, n: Node): EpochModel = copy(nodes = nodes.updated(i, n))

  def start(e: Long): Option[EpochModel] =
    Option.when(e == next)(copy(next = next + 1, latest = e, cfg = cfg.updated(e, members)))

  def admit(e: Long, c: Vector[Int], n: Long, m: Seq[Int]): Option[EpochModel] =
    Option.when(
      e == latest && wlog.contains(e) && isQuorum(c, m) && m.forall(took(e, _, n)) &&
        acked.forall((x, p) => x != e || p.length <= n)
    )(copy(next = next + 1, members = c, cfg = cfg.updated(e, c)))

  /** Whether node `i` took a log of epoch `e` with at least `n` entries */
  def took(e: Long, i: Int, n: Long): Boolean = node(i).acc.exists((ae, len) => ae == e && n <= len)

  def sealNode(e: Long, i: Int): Option[EpochModel] =
    val n = node(i)
    Option.when(cfg.contains(e) && !wlog.contains(e) && n.promised <= e) {
      upd(i, n.copy(promised = e)).copy(replies =
        replies.updated(e, replies.getOrElse(e, Vector.empty) :+ Reply(i, n.epoch, n.log))
      )
    }

  /** A seal that reaches node `i` after epoch `e` recovered: the node only raises its promise */
  def lateSeal(e: Long, i: Int): Option[EpochModel] =
    val n = node(i)
    Option.when(cfg.contains(e) && wlog.contains(e) && n.promised <= e)(
      upd(i, n.copy(promised = e))
    )

  def recover(e: Long, m: Seq[Int]): Option[(EpochModel, Reply)] =
    val rs = replies.getOrElse(e, Vector.empty)
    if cfg.contains(e) && !wlog.contains(e) && isQuorum(cfg(e), m) &&
      m.forall(i => rs.exists(_.node == i))
    then
      best(rs.filter(r => m.contains(r.node))).map { rb =>
        (copy(wlog = wlog.updated(e, rb.log), base = base.updated(e, rb.log)), rb)
      }
    else
      None

  def append(e: Long, xs: Seq[Int]): Option[EpochModel] = wlog
    .get(e)
    .map(l => copy(wlog = wlog.updated(e, l ++ xs)))

  def deliver(e: Long, i: Int, n: Long): Option[EpochModel] = wlog
    .get(e)
    .flatMap { l =>
      val nd = node(i)
      Option.when(
        base.getOrElse(e, Vector.empty).length <= n && n <= l.length && nd.promised <= e &&
          (nd.epoch < e || nd.log.length < n)
      ) {
        val taken = l.take(n.toInt)
        upd(i, Node(e, e, taken, nd.acc :+ (e -> taken.length)))
      }
    }

  def ack(e: Long, n: Long, m: Seq[Int]): Option[EpochModel] = wlog
    .get(e)
    .flatMap { l =>
      Option.when(isQuorum(cfg(e), m) && n <= l.length && m.forall(took(e, _, n)))(
        copy(acked = acked :+ (e -> l.take(n.toInt)))
      )
    }

end EpochModel

object EpochModel:
  /**
    * A node: its promise, the epoch and log it holds, and (ghost) the epoch and length of every log
    * it took
    */
  case class Node(promised: Long, epoch: Long, log: Vector[Int], acc: Vector[(Long, Int)])

  case class Reply(node: Int, epoch: Long, log: Vector[Int])

  /** `Epoch.init`: epoch 0's writer has the empty log, and every node holds it */
  def init(members: Vector[Int]): EpochModel = EpochModel(
    1,
    0,
    members,
    Map(0L -> members),
    Map.empty,
    Map(0L -> Vector.empty),
    Map.empty,
    Map.empty,
    Vector.empty
  )

  /** `r` is at least as up to date as `b`: a later epoch, or the same epoch and no shorter */
  private def better(r: Reply, b: Reply): Boolean =
    b.epoch < r.epoch || (b.epoch == r.epoch && b.log.length <= r.log.length)

  /** `Epoch.best`: folds from the right, so the first of equally up to date replies wins */
  def best(rs: Seq[Reply]): Option[Reply] =
    rs.foldRight(Option.empty[Reply]) {
      case (r, None) =>
        Some(r)
      case (r, Some(b)) =>
        if better(r, b) then
          Some(r)
        else
          Some(b)
    }

end EpochModel
