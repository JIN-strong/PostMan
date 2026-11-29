package org.stanalysis.operations.query.join

import org.locationtech.jts.geom.Envelope
import org.locationtech.jts.index.strtree.STRtree
import org.stanalysis.common.util.IntArray
import org.stanalysis.core.partitioner.GridPartitioner
import org.stanalysis.core.partitioner.rtree.RSBalancePartitioner
import org.stanalysis.core.spatialType.EnvelopeNDLite

import scala.collection.JavaConverters._

object SpatialJoinHelper {
  private[stanalysis] trait CellRouting extends Serializable {
    def candidates(box: Envelope): Iterator[Int]
    def owner(x: Double, y: Double): Int
  }

  /** Only two axis ranges and the overall bounds are needed, independent of cell count. */
  private[stanalysis] class ClosedGrid(grid: GridPartitioner) extends CellRouting {
    private val extent = grid.getEnvelope
    private val nx = grid.numPartitions(0)
    private val ny = grid.numPartitions(1)

    // Compare against the same weighted boundary coordinates as GridPartitioner.getPartitionMBR.
    // At equality the lower bound includes the preceding cell and the upper bound includes the next.
    private def cell(d: Int, n: Int, value: Double, upper: Boolean): Int = {
      var lo = 0
      var hi = n - 1
      while (lo < hi) {
        val edge = lo + (hi - lo + 1) / 2
        val coordinate = (extent.getMinCoord(d) * (n - edge) + extent.getMaxCoord(d) * edge) / n
        if (value > coordinate || (upper && value == coordinate)) lo = edge else hi = edge - 1
      }
      lo
    }

    override def candidates(box: Envelope): Iterator[Int] = {
      if (box.isNull || box.getMaxX < extent.getMinCoord(0) || box.getMinX > extent.getMaxCoord(0) ||
          box.getMaxY < extent.getMinCoord(1) || box.getMinY > extent.getMaxCoord(1)) return Iterator.empty
      val xs = cell(0, nx, box.getMinX, upper = false) to cell(0, nx, box.getMaxX, upper = true)
      val ys = cell(1, ny, box.getMinY, upper = false) to cell(1, ny, box.getMaxY, upper = true)
      for (y <- ys.iterator; x <- xs.iterator) yield y * nx + x
    }

    override def owner(x: Double, y: Double): Int =
      cell(1, ny, y, upper = false) * nx + cell(0, nx, x, upper = false)
  }

  /** The R-star auxiliary search tree covers the full domain, including outside sampled leaf MBRs. */
  private[stanalysis] class RStarRouting(partitioner: RSBalancePartitioner) extends CellRouting {
    override def candidates(box: Envelope): Iterator[Int] = {
      if (box.isNull) return Iterator.empty
      val expanded = new EnvelopeNDLite(2, Math.nextDown(box.getMinX), Math.nextDown(box.getMinY),
        Math.nextUp(box.getMaxX), Math.nextUp(box.getMaxY))
      val ids = new IntArray
      partitioner.overlapPartitions(expanded, ids)
      (0 until ids.size).iterator.map(ids.get)
    }

    override def owner(x: Double, y: Double): Int =
      partitioner.overlapPartition(new EnvelopeNDLite(2, x, y, x, y))
  }

  /** A closed 2-D broad phase. The caller selects the exact boundary convention. */
  private[stanalysis] class CellIndex(cells: IndexedSeq[EnvelopeNDLite]) extends Serializable {
    private val tree = new STRtree
    cells.indices.foreach { i =>
      if (!cells(i).isEmpty) tree.insert(bounds(cells(i)), Int.box(i))
    }
    tree.build()

    def candidates(box: Envelope): Iterator[Int] =
      tree.query(box).asScala.iterator.map(_.asInstanceOf[Int])

    /** Select the side that actually holds this feature at the reference point. At an
     * internal edge an ending shape belongs below it, while a spanning or starting
     * shape belongs above it. File indexes may shrink cells to their data bounds, so
     * an upper edge with no neighbor is owned by the only enclosing cell.
     */
    def ownsReference(cell: EnvelopeNDLite, shape: Envelope, x: Double, y: Double): Boolean = {
      def edgeRank(c: EnvelopeNDLite): Int = {
        def preferred(d: Int, ref: Double, lo: Double, hi: Double): Boolean =
          if (hi == ref && lo < ref) ref > c.getMinCoord(d) else ref < c.getMaxCoord(d)
        val xRank = if (preferred(0, x, shape.getMinX, shape.getMaxX)) 0 else 2
        val yRank = if (preferred(1, y, shape.getMinY, shape.getMaxY)) 0 else 1
        xRank + yRank
      }
      val rank = edgeRank(cell)
      rank == 0 || !candidates(new Envelope(x, x, y, y)).exists(i => edgeRank(cells(i)) < rank)
    }
  }

  private def bounds(b: EnvelopeNDLite): Envelope =
    new Envelope(b.getMinCoord(0), b.getMaxCoord(0), b.getMinCoord(1), b.getMaxCoord(1))

  def planeSweepRectangles(boxes1: IndexedSeq[EnvelopeNDLite], boxes2: IndexedSeq[EnvelopeNDLite],
                           result: (Int, Int) => Unit): Unit =
    matchRectangles(boxes1, boxes2, includeBoundary = false, result)

  private[join] def matchRectangles(left: IndexedSeq[EnvelopeNDLite], right: IndexedSeq[EnvelopeNDLite],
                                    includeBoundary: Boolean, result: (Int, Int) => Unit): Unit = {
    // Keep the original n-dimensional oracle, including its treatment of empty/zero-dimensional boxes.
    def indexable(box: EnvelopeNDLite): Boolean = box.getCoordinateDimension >= 2 && !box.isEmpty
    val (indexed, rest) = right.indices.partition(i => indexable(right(i)))
    val index = new CellIndex(indexed.map(right))
    for (i <- left.indices) {
      val candidates = if (indexable(left(i)))
        index.candidates(bounds(left(i))).map(indexed) ++ rest.iterator
      else right.indices.iterator
      candidates.foreach { j =>
        val matches = if (includeBoundary) !left(i).intersectionEnvelope(right(j)).isEmpty
        else left(i).intersectsEnvelope(right(j))
        if (matches) result(i, j)
      }
    }
  }
}
