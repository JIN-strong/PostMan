package org.stanalysis.operations.query

import org.stanalysis.core.spatialType.IFeature
import org.locationtech.jts.geom.{Geometry, Point}
import org.locationtech.jts.index.SpatialIndex
import org.locationtech.jts.index.strtree.{ItemBoundable, ItemDistance, STRtree}

import java.util
import java.util.PriorityQueue
import scala.collection.JavaConverters._

class FeatureKnnJudgement(queryCenter: Geometry, k: Int) extends Serializable {
  def knnJudgement(iter: Iterator[IFeature]): Iterator[IFeature] = {
    val pq = new PriorityQueue[IFeature](k, new FeatureDistanceComparator(queryCenter, false))
    while (iter.hasNext) {
      if (pq.size() < k) {
        pq.offer(iter.next())
      } else {
        val curpoint = iter.next()
        val distance = curpoint.getGeometry.distance(queryCenter)
        val largestDistanceInPriQueue = if (pq.peek() != null) pq.peek().getGeometry.distance(queryCenter) else 0.0
        if (largestDistanceInPriQueue > distance) {
          pq.poll()
          pq.offer(curpoint)
        }
      }
    }
    val res = new util.ArrayList[IFeature]()
    if (pq.size() >= k) {
      for (_ <- 0 until k) {
        res.add(pq.poll())
      }
    } else {
      for (_ <- 0 until pq.size()) {
        res.add(pq.poll())
      }
    }
    res.iterator().asScala
  }
}

class FeatureDistanceComparator(queryCenter: Geometry, normalOrder: Boolean) extends Ordering[IFeature] {
  def compare(p1: IFeature, p2: IFeature): Int = {
    val distance1 = p1.getGeometry.distance(queryCenter)
    val distance2 = p2.getGeometry.distance(queryCenter)
    if (normalOrder)
      distance1.compare(distance2)
    else
      distance2.compare(distance1)
  }
}

class FeatureKnnJudgementUsingIndex(queryCenter: Geometry, k: Int) extends Serializable {
  def knnJudgement(treeIndexes: Iterator[SpatialIndex]): Iterator[IFeature] = {
    val treeIndex = treeIndexes.next()
    val localK = treeIndex.asInstanceOf[STRtree].nearestNeighbour(queryCenter.getEnvelopeInternal, queryCenter, new FeatureItemDistance, k)
    val result = new util.ArrayList[IFeature]
    for (i <- 0 until localK.length) {
      result.add(localK(i).asInstanceOf[IFeature])
    }
    result.iterator.asScala
  }
}

class FeatureItemDistance extends ItemDistance {
  override def distance(item1: ItemBoundable, item2: ItemBoundable): Double = {
    if (item1 eq item2) return Double.MaxValue
    val distance: Double = (item1.getItem, item2.getItem) match {
      case (p: Point, i: IFeature) => p.distance(i.getGeometry)
      case (i: IFeature, p: Point) => p.distance(i.getGeometry)
      case _ => throw new IllegalArgumentException("Wrong item type")
    }
    distance
  }
}

