package org.stanalysis.operations.analyst.DBSCAN

import org.stanalysis.core.spatialType.IFeature
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.apache.spark.mllib.linalg.{Vector, Vectors}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema
import org.apache.spark.sql.types.{IntegerType, StructType}
import org.locationtech.jts.geom.{Coordinate, Geometry}

object DBSCANCluster {
  // Feature's compact wire format omits field metadata, nullability and several SQL types.
  private final class FeatureRow(values: Array[Any], schema: StructType)
    extends GenericRowWithSchema(values, schema) with IFeature

  def apply(dataset: SpatialRDD, eps: Double, minPoints: Int, maxPointsPerPartition: Int, dimension: Int): RDD[(Int, IFeature)] = {
    if (dataset.map(_ => ()).isEmpty()) return dataset.context.emptyRDD[(Int, IFeature)]

    val features = dataset.keyBy(feature => geometryToVector(feature.getGeometry, dimension))
    val model = DBSCAN.train(features.keys, eps, minPoints, maxPointsPerPartition)
    attachLabels(features, model.labeledPoints.map(point => (point.vector, point.cluster)))
  }

  private[DBSCAN] def attachLabels(features: RDD[(Vector, IFeature)],
                                   labels: RDD[(Vector, Int)]): RDD[(Int, IFeature)] = {
    val positiveLabels = labels.filter(_._2 > 0).reduceByKey(math.min(_, _))
    val rows = features.mapValues(feature => new FeatureRow(feature.toSeq.toArray, feature.schema))
    rows.leftOuterJoin(positiveLabels).values.map {
      case (feature, cluster) => (cluster.getOrElse(0), feature)
    }
  }

  def toSpatial(dataset: SpatialRDD, eps: Double, minPoints: Int, maxPointsPerPartition: Int, dimension: Int): SpatialRDD =
    apply(dataset, eps, minPoints, maxPointsPerPartition, dimension)
      .map { case (cluster, feature) =>
        new FeatureRow((feature.toSeq :+ cluster).toArray, feature.schema.add("clusterID", IntegerType))
      }

  def geometryToVector(geometry: Geometry, dimension: Int): Vector = {
    val coordinates: Array[Coordinate] = geometry.getCoordinates
    val vector: Vector = Vectors.dense({
      val x = dimension match {
        case 1 => coordinates.map(coord => coord.getOrdinate(0))
        case 2 => coordinates.flatMap(coord => Array(coord.getOrdinate(0), coord.getOrdinate(1)))
        case 3 => coordinates.flatMap(coord => Array(coord.getOrdinate(0), coord.getOrdinate(1), coord.getOrdinate(2)))
        case _ => throw new IllegalArgumentException("dimension must be 1, 2 or 3")
      }
      x.map(value => if (value.isNaN) 0.0 else value)
    })
    vector
  }

}
