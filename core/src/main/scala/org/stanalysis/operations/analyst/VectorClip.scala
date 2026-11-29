package org.stanalysis.operations.analyst

import org.stanalysis.common.util.{OperationParam, STOptions}
import org.stanalysis.core.spatialType.{Feature, IFeature}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.apache.log4j.{LogManager, Logger}
import org.apache.spark.SparkContext
import org.apache.spark.broadcast.Broadcast
import org.locationtech.jts.geom._

object VectorClip {
  @OperationParam(
    description = "if inside is true, the clip result is inside the clip window, else the clip result is outside the clip window",
    required = false,
    defaultValue = "true"
  )
  val inside = "VectorClip.inside"
  private val log: Logger = LogManager.getLogger(getClass)

  /**
   * Clip vector features against a window.
   *
   * @param spatialRDD input dataset
   * @param clipWindow clipping polygon
   * @param inside true keeps features inside the window, false keeps features outside
   * @tparam T geometry subtype
   * @return clipped RDD
   */
  def vectorClipRDD(spatialRDD: SpatialRDD, clipWindow: Polygon, inside: Boolean
                   ): SpatialRDD = {
    log.warn("Vector cropping input type only supports LineString or Polygon. Point and MultiPoint will be passed!")
    val filtered = filterByGeometryType(spatialRDD, classOf[Polygon], classOf[MultiPolygon], classOf[LineString], classOf[MultiLineString])
    val sparkContext: SparkContext = filtered.context
    val regionBroadcast: Broadcast[Polygon] = sparkContext.broadcast(clipWindow)
    filtered.map(feature => {
      val region: Polygon = regionBroadcast.value
      clipGeometryInsideOrOutside(feature, region, inside)
    })
  }

  private def clipGeometryInsideOrOutside(feature: IFeature, region: Polygon, inside: Boolean): IFeature = {
    var resultGeometry: IFeature = null
    if (!feature.getGeometry.getEnvelope.intersects(region)) {
      return resultGeometry
    }

    if (inside) {
      // Perform inside clipping by intersecting input geometry with the region
      resultGeometry = clipGeometry(feature, region)
    } else {
      // Perform outside clipping by taking the difference of input geometry and the region
      val complementRegion: Geometry = feature.getGeometry.getEnvelope.difference(region)
      resultGeometry = clipGeometry(feature, complementRegion)
    }
    resultGeometry
  }

  private def clipGeometry(feature: IFeature, complementRegion: Geometry): IFeature = {
    val intersection: Geometry = feature.getGeometry.intersection(complementRegion)
    Feature.create(feature, intersection)
  }

  private def filterByGeometryType(
                                    spatialRDD: SpatialRDD,
                                    geometryTypes: Class[_]*
                                  ): SpatialRDD = {
    spatialRDD.filter(geom => geometryTypes.exists(t => t.isInstance(geom.getGeometry)))
  }
}
