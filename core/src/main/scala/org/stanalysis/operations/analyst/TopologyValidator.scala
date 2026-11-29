package org.stanalysis.operations.analyst

import org.stanalysis.common.util.OperationParam
import org.stanalysis.core.spatialType.{Feature, IFeature}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.operations.analyst.TopologyValidatorType.TopologyValidatorType
import org.apache.log4j.{LogManager, Logger}
import org.locationtech.jts.geom._

object TopologyValidator {
  private val log: Logger = LogManager.getLogger(getClass)
  @OperationParam(
    description = "TopologyValidator type",
    required = false,
    defaultValue = "REGION_NO_SELF_INTERSECTION"
  )
  val Type = "TopologyValidator.type"
  /**
   * Check overlaps inside one dataset.
   *
   * @param geometryRDD input dataset
   * @param topologyValidatorType topology rule
   * @tparam T left geometry subtype
   * @tparam U right geometry subtype
   * @return pairs of geometries that violate the rule
   */
  def TopologyCheckInsideDataset(geometryRDD: SpatialRDD, topologyValidatorType: TopologyValidatorType): SpatialRDD = {
    val result: SpatialRDD = topologyValidatorType match {
      case TopologyValidatorType.LINE_NO_OVERLAP =>
        checkIntersectInside(filterByGeometryType(geometryRDD, classOf[LineString], classOf[MultiLineString]))
      case TopologyValidatorType.REGION_NO_SELF_INTERSECTION =>
        checkIntersectInside(filterByGeometryType(geometryRDD, classOf[Polygon], classOf[MultiPolygon]))
      case TopologyValidatorType.POINT_NO_IDENTICAL =>
        checkIntersectInside(filterByGeometryType(geometryRDD, classOf[Point], classOf[MultiPoint]))
      case _ =>
        throw new IllegalArgumentException(s"Unsupported DatasetInside Overlay Type: $topologyValidatorType")
    }
    result
  }

  private def checkIntersectInside(geometryRDD: SpatialRDD): SpatialRDD = {
    val result: SpatialRDD = IntersectCheck(geometryRDD, geometryRDD)
    result
  }

  /**
   * Check topology between two datasets.
   *
   * @param geometryRDD1 first dataset
   * @param geometryRDD2 second dataset
   * @param topologyValidatorType topology rule
   * @return pairs of geometries that violate the rule
   */
  def TopologyCheckBetweenDataset(geometryRDD1: SpatialRDD,
                                  geometryRDD2: SpatialRDD,
                                  topologyValidatorType: TopologyValidatorType): SpatialRDD = {
    topologyValidatorType match {
      case TopologyValidatorType.LINE_NO_OVERLAP_WITH | TopologyValidatorType.REGION_NO_OVERLAP_WITH =>
        checkIntersectMutual(
          filterByGeometryType(geometryRDD1, classOf[LineString], classOf[MultiLineString]),
          filterByGeometryType(geometryRDD2, classOf[LineString], classOf[MultiLineString])
        )
      case TopologyValidatorType.REGION_COVERED_BY_REGION | TopologyValidatorType.REGION_BOUNDARY_COVERED_BY_REGION_BOUNDARY =>
        checkCoverMutual(geometryRDD1, geometryRDD2, topologyValidatorType)
      case _ =>
        throw new IllegalArgumentException(s"Unsupported Dataset Between Overlay Type: $topologyValidatorType")
    }
  }

  private def filterByGeometryType(spatialRDD: SpatialRDD,
                                   geometryTypes: Class[_]*): SpatialRDD = {
    spatialRDD.filter(geom => geometryTypes.exists(t => t.isInstance(geom.getGeometry)))
  }

  private def checkIntersectMutual(geometryRDD1: SpatialRDD, geometryRDD2: SpatialRDD): SpatialRDD = {
    val result: SpatialRDD = IntersectCheck(geometryRDD1, geometryRDD2)
    result
  }

  private def IntersectCheck(leftRDD: SpatialRDD, rightRDD: SpatialRDD): SpatialRDD = {
    val judgement = new LoopIntersectJudgement
    leftRDD.zipPartitions(rightRDD)(judgement.call)
  }

  private def checkCoverMutual(geometryRDD1: SpatialRDD, geometryRDD2: SpatialRDD, topologyValidatorType: TopologyValidatorType): SpatialRDD = {
    val joinResult: SpatialRDD = {
      val judgement = new CoverMutualJudgement(topologyValidatorType)
      geometryRDD1.zipPartitions(geometryRDD2)(judgement.call)
    }
    joinResult
  }
}

class LoopIntersectJudgement extends Serializable {
  def call(feature1Iterator: Iterator[IFeature], feature2Iterator: Iterator[IFeature]): Iterator[IFeature] = {
    if (!feature1Iterator.hasNext || !feature2Iterator.hasNext) {
      return Iterator.empty
    }
    val feature1List = feature1Iterator.toList
    val result = for {
      feature2 <- feature2Iterator
      feature1 <- feature1List
      if feature1.getGeometry.intersects(feature2.getGeometry)
    } yield Feature.concat(feature1, feature2)
    result
  }
}

class CoverMutualJudgement(val topologyValidatorType: TopologyValidatorType) extends Serializable {
  def call(feature1Iterator: Iterator[IFeature], feature2Iterator: Iterator[IFeature]): Iterator[IFeature] = {
    if (!feature1Iterator.hasNext || !feature2Iterator.hasNext) {
      return Iterator.empty
    }
    val feature1List = feature1Iterator.toList
    if (this.topologyValidatorType == TopologyValidatorType.REGION_COVERED_BY_REGION) {
      val result = for {
        feature2 <- feature2Iterator
        feature1 <- feature1List
        if !feature1.getGeometry.coveredBy(feature2.getGeometry)
      } yield feature1
      return result
    } else if (this.topologyValidatorType == TopologyValidatorType.REGION_BOUNDARY_COVERED_BY_REGION_BOUNDARY) {
      val result = for {
        feature2 <- feature2Iterator
        feature1 <- feature1List
        if !feature1.getGeometry.getBoundary.coveredBy(feature2.getGeometry.getBoundary)
      } yield feature1
      return result
    }
    Iterator.empty
  }
}


object TopologyValidatorType extends Enumeration {
  type TopologyValidatorType = Value

  val POINT_NO_IDENTICAL,
  LINE_NO_OVERLAP,
  LINE_NO_OVERLAP_WITH,
  REGION_COVERED_BY_REGION,
  REGION_BOUNDARY_COVERED_BY_REGION_BOUNDARY,
  REGION_NO_SELF_INTERSECTION,
  REGION_NO_OVERLAP_WITH = Value

  def getTopologyValidatorType(str: String): TopologyValidatorType =
    values.find(_.toString.equalsIgnoreCase(str)).orNull
}
