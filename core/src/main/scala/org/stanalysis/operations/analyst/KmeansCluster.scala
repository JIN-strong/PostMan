package org.stanalysis.operations.analyst

import org.stanalysis.core.spatialType.{Feature, IFeature}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.apache.log4j.LogManager
import org.apache.spark.mllib.clustering.{KMeans, KMeansModel}
import org.apache.spark.mllib.linalg.{Vector, Vectors}
import org.apache.spark.rdd.RDD
import org.locationtech.jts.geom.{Coordinate, Geometry}

object KmeansCluster extends Serializable {
  val Log = LogManager.getLogger(getClass)

  def apply(dataset: SpatialRDD, numClusters: Int, numIterations: Int, dimension: Int): RDD[(Int, IFeature)] = {
    val data: RDD[Vector] = dataset.map(feature => {
      geometryToVector(feature.getGeometry, dimension)
    })
    val kMeansModel: KMeansModel = KMeans.train(data, numClusters, numIterations)
    val clusteredData = dataset.map(feature => {
      val vector: Vector = geometryToVector(feature.getGeometry, dimension)
      val cluster: Int = kMeansModel.predict(vector)
      (cluster, feature)
    })
    clusteredData
  }

  def toSpatialRDD(dataset: SpatialRDD, numClusters: Int, numIterations: Int, dimension: Int): SpatialRDD = {
    val data: RDD[Vector] = dataset.map(feature => {
      geometryToVector(feature.getGeometry, dimension)
    })
    val kMeansModel: KMeansModel = KMeans.train(data, numClusters, numIterations)
    val clusteredData = dataset.map(feature => {
      val vector: Vector = geometryToVector(feature.getGeometry, dimension)
      val cluster: Int = kMeansModel.predict(vector)
      Feature.append(feature, cluster, "clusterID")
    })
    clusteredData
  }

  private def geometryToVector(geometry: Geometry, dimension: Int): Vector = {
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
