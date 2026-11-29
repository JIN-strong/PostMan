package org.apache.spark.sql.udf.dataFrameAPI

import org.stanalysis.common.util.STOptions
import org.stanalysis.core.operations.SpatialJoinAlgorithms.{ESJDistributedAlgorithm, ESJPredicate}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.io.formatv1.function.SpatialReader
import org.stanalysis.io.formatv1.function.SpatialReader.rddToDataFrame
import org.stanalysis.operations.analyst.trajectory.TimedTrajectory
import org.apache.spark.sql.types.{StructField, StructType}
import org.apache.spark.sql.udt.GeometryDataType
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.util.LongAccumulator
import org.locationtech.jts.geom.{Geometry, Polygon}

trait DataframeMixin$ {
  implicit class AnalysisDataframeFunctions(df: DataFrame) {
    def knn(queryCenter: Geometry, k: Int): DataFrame = rddToDataFrame(df.sparkSession, df.toSpatialRDD.KNNQuery(queryCenter, k))

    def rangeQuery(range: Geometry, mbrCount: LongAccumulator = null): DataFrame = rddToDataFrame(df.sparkSession, df.toSpatialRDD.rangeQuery(range, mbrCount))

    def spatialJoin(other: DataFrame, predicate: ESJPredicate = ESJPredicate.Intersects, algorithm: ESJDistributedAlgorithm = null): DataFrame = {
      val left = df.toSpatialRDD.filter(_.getGeometry != null)
      val right = other.toSpatialRDD.filter(_.getGeometry != null)
      val rdd = left.spatialJoin(right, predicate, algorithm)
      // Feature.create(row, null) retains an existing geometry column in place or prepends g.
      def featureFields(input: DataFrame): Seq[StructField] =
        if (input.schema.exists(_.dataType == GeometryDataType)) input.schema.fields.toSeq
        else StructField("g", GeometryDataType) +: input.schema.fields.toSeq
      val mergedSchema = StructType(featureFields(df) ++ featureFields(other))
      df.sparkSession.createDataFrame(rdd.map { case (row1, row2) =>
        Row.merge(row1, row2)
      }, mergedSchema)
    }

    def distanceJoin(other: DataFrame, distance: Double, algorithm: ESJDistributedAlgorithm = null,
                     mbrCount: LongAccumulator = null, opts: STOptions = new STOptions()): DataFrame = {
      val left = df.toSpatialRDD.filter(f => f.getGeometry != null && !f.getGeometry.isEmpty)
      val right = other.toSpatialRDD.filter(f => f.getGeometry != null && !f.getGeometry.isEmpty)
      val rdd = left.distanceJoin(right, distance, algorithm, mbrCount, opts)
      def featureFields(input: DataFrame): Seq[StructField] =
        if (input.schema.exists(_.dataType == GeometryDataType)) input.schema.fields.toSeq
        else StructField("g", GeometryDataType) +: input.schema.fields.toSeq
      val mergedSchema = StructType(featureFields(df) ++ featureFields(other))
      df.sparkSession.createDataFrame(rdd.map { case (row1, row2) =>
        Row.merge(row1, row2)
      }, mergedSchema)
    }

    def kmeansCluster(numClusters: Int, numIterations: Int, dimension: Int): DataFrame = rddToDataFrame(df.sparkSession, df.toSpatialRDD.kmeansCluster(numClusters, numIterations, dimension))

    def dbscanCluster(eps: Double, minPoints: Int, maxPointsPerPartition: Int, dimension: Int): DataFrame = rddToDataFrame(df.sparkSession, df.toSpatialRDD.dbscanCluster(eps, minPoints, maxPointsPerPartition, dimension))

    def bufferAnalyst(conf: STOptions): DataFrame = rddToDataFrame(df.sparkSession, df.toSpatialRDD.bufferAnalyst(conf))

    def kernelDensityAnalyst(opts: STOptions, needAttribute: String): DataFrame = rddToDataFrame(df.sparkSession, df.toSpatialRDD.kernelDensityAnalyst(opts, needAttribute))

    def vectorClip(clipWindow: Polygon, opts: STOptions): DataFrame = rddToDataFrame(df.sparkSession, df.toSpatialRDD.vectorClip(clipWindow, opts))

    def overlayAnalyst(spatialdf: DataFrame, opts: STOptions): DataFrame = rddToDataFrame(df.sparkSession, df.toSpatialRDD.overlayAnalyst(spatialdf.toSpatialRDD, opts))

    def topologyValidator(opts: STOptions, spatialRDD: Option[SpatialRDD] = None): DataFrame = rddToDataFrame(df.sparkSession, df.toSpatialRDD.topologyValidator(opts, spatialRDD))

    def zonalAnalyst(zones: Array[Geometry], needAttributes: Array[String], opts: STOptions): DataFrame = rddToDataFrame(df.sparkSession, df.toSpatialRDD.zonalAnalyst(zones, needAttributes, opts))

    def odAnalyst(range: (Geometry, Geometry), needAttributes: Array[String], opts: STOptions): DataFrame = rddToDataFrame(df.sparkSession, df.toSpatialRDD.odAnalyst(range, needAttributes, opts))

    def trajectorySegments(groupField: String, timeField: String,
                           maxGapMillis: Long = Long.MaxValue): DataFrame = {
      val groupType =
        if (groupField == null) null
        else df.schema(groupField).dataType
      val outputSchema = TimedTrajectory.outputSchema(groupField, groupType)
      val segments = TimedTrajectory.buildTrajectorySegments(
        df.toSpatialRDD, groupField, timeField, maxGapMillis)
      df.sparkSession.createDataFrame(segments.map(_.asInstanceOf[Row]), outputSchema)
    }

    def toSpatialRDD: SpatialRDD = SpatialReader.dataFrameToSpatialRDD(df)


  }
}

object DataframeMixin$ extends DataframeMixin$
