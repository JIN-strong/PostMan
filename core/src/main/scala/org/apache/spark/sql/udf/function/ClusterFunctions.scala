package org.apache.spark.sql.udf.function

import org.apache.spark.SparkContext
import org.apache.spark.mllib.clustering.{KMeans, KMeansModel}
import org.apache.spark.mllib.linalg.{Vector, Vectors}
import org.apache.spark.sql.expressions.Aggregator
import org.apache.spark.sql.{Encoder, Encoders}
import org.locationtech.jts.geom.{Coordinate, Geometry}


class KMeansAggregator(numClusters: Int, numIterations: Int, dimension: Int, sc: SparkContext) extends Aggregator[Geometry, Seq[(Geometry, Vector)], Seq[(Geometry, Int)]] {

  // Initialize the aggregation buffer.
  override def zero: Seq[(Geometry, Vector)] = Seq.empty[(Geometry, Vector)]

  // Add one geometry to the buffer.
  override def reduce(buffer: Seq[(Geometry, Vector)], geometry: Geometry): Seq[(Geometry, Vector)] = {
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
    buffer :+ (geometry, vector)
  }

  // Merge two aggregation buffers.
  override def merge(b1: Seq[(Geometry, Vector)], b2: Seq[(Geometry, Vector)]): Seq[(Geometry, Vector)] = {
    b1 ++ b2
  }

  // Train the model and return cluster assignments.
  override def finish(reduction: Seq[(Geometry, Vector)]): Seq[(Geometry, Int)] = {
    val data = sc.parallelize(reduction)
    val kMeansModel: KMeansModel = KMeans.train(data.map(_._2), numClusters, numIterations)
    val clusteredData = reduction.map(vector => {
      val cluster: Int = kMeansModel.predict(vector._2)
      (vector._1, cluster)
    })
    clusteredData
  }

  def bufferEncoder: Encoder[Seq[(Geometry, Vector)]] = Encoders.kryo[Seq[(Geometry, Vector)]]

  def outputEncoder: Encoder[Seq[(Geometry, Int)]] = Encoders.kryo[Seq[(Geometry, Int)]]

}

