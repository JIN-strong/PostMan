package org.stanalysis.operations.analyst

import org.stanalysis.cli.SpatialJoin.spatialJoinBNLJ
import org.stanalysis.common.geoFunc.Circle
import org.stanalysis.common.util.OperationParam
import org.stanalysis.core.operations.SpatialJoinAlgorithms.ESJPredicate
import org.stanalysis.core.spatialType.{Feature, IFeature}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.types.DoubleType
import org.locationtech.jts.geom._

import java.io.Serializable

object KernelDensityAnalyst extends Serializable {
  @OperationParam(
    description = "The resolution of KernelDensityAnalyst",
    required = false,
    defaultValue = "1.0"
  )
  val resolution = "KernelDensityAnalyst.resolution"

  @OperationParam(
    description = "The searchRadius of KernelDensityAnalyst",
    required = false,
    defaultValue = "1.0"
  )
  val searchRadius = "KernelDensityAnalyst.searchRadius"


  def  calculateDensity(params: KernelDensityEstimationParams, geometryRDD: SpatialRDD, needAttribute: String): SpatialRDD = {
    val sparkContext: SparkContext = geometryRDD.context
    require(geometryRDD.summary.getCoordinateDimension == 2, "Only 2D geometries are supported")
    val circleRDD = calcGridCircle(sparkContext, params: KernelDensityEstimationParams, geometryRDD.summary.toJTSEnvelope, geometryRDD.getNumPartitions)
    val GeometryWithinGrid: RDD[(IFeature, Iterable[IFeature])] = spatialJoinBNLJ(circleRDD, geometryRDD, ESJPredicate.Intersects).groupByKey()
    val densityRDD: SpatialRDD = GeometryWithinGrid.map { tuple =>
      val midPoint = tuple._1.asInstanceOf[Feature].getGeometry.asInstanceOf[Circle].getCenterPoint
      val geometryList = tuple._2
      val density = calcMidPointDensity(params: KernelDensityEstimationParams, midPoint, geometryList, needAttribute)
      Feature.create(midPoint, Array("DensityValue"), Array(DoubleType), Array(density))
    }
    densityRDD
  }

  private def calcMidPointDensity(params: KernelDensityEstimationParams, midPoint: Point, geometryList: Iterable[IFeature], needAttribute: String): Double = {
    val searchRadius = params.searchRadius
    var densitySum = 0.0

    geometryList.foreach {
      case feature if checkGeometryType(feature.getGeometry) =>
        val scale = midPoint.distance(feature.getGeometry) / searchRadius
        val density = (3 * math.pow(1 - math.pow(scale, 2), 2)) / (math.Pi * math.pow(searchRadius, 2))

        needAttribute match {
          case "default" => densitySum += density
          case _ =>
            val value = feature.getAs[String](needAttribute).toDouble
            densitySum += density * value
        }
      case _ =>
    }

    densitySum
  }

  private def checkGeometryType(geometry: Geometry): Boolean = {
    geometry match {
      case _: Point | _: LineString => true
      case _ => throw new RuntimeException(s"Unsupported feature type: ${geometry.getClass.getSimpleName}")
    }
  }

  private def calcGridCircle(sparkContext: SparkContext, params: KernelDensityEstimationParams, envelope: Envelope, partitionNumber: Int): SpatialRDD = {
    val size = math.max(envelope.getWidth, envelope.getHeight)
    val grids = math.ceil(size / params.resolution).toInt
    val minX = envelope.getMinX
    val minY = envelope.getMinY

    val gridList = for {
      row <- 0 until grids
      col <- 0 until grids
      x = minX + col * params.resolution + 0.5 * params.resolution
      y = minY + row * params.resolution + 0.5 * params.resolution
    } yield new GeometryFactory().createPoint(new Coordinate(x, y))

    sparkContext.parallelize(gridList, partitionNumber).map { feature =>
      Feature.create(null, new Circle(feature, params.searchRadius))
    }
  }
}

case class KernelDensityEstimationParams(var resolution: Double, var searchRadius: Double) 