package org.stanalysis.operations.analyst

import org.stanalysis.common.util.STOptions
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.operations.analyst.BufferAnalyst.{createBuffer, createLineOneSideBuffer, createMultiBuffer, mapStringToEndCapStyle}
import org.stanalysis.operations.analyst.DBSCAN.DBSCANCluster
import org.stanalysis.operations.analyst.TopologyValidatorType.getTopologyValidatorType
import org.stanalysis.operations.analyst.VectorClip.inside
import org.stanalysis.operations.analyst.trajectory.{ODAnalyst, ODAnalystStatisticalType, TimedTrajectory}
import org.locationtech.jts.geom.{Envelope, Geometry, Polygon}

trait AnalystMixin {

  implicit class AnalystMixinFunctions(rdd: SpatialRDD) {

    /**
     * bufferAnalyst
     *
     * @param conf STOptions
     * @return SpatialRDD
     */
    def bufferAnalyst(conf: STOptions): SpatialRDD = {
      val distances = conf.getArray(BufferAnalyst.distance, Array {
        "1.0"
      })
      val bufferAnalystType = conf.getString(BufferAnalyst.bufferAnalystType, "Buffer")
      val quadrantSegments = conf.getInt(BufferAnalyst.quadrantSegments, 8)
      val endCapStyle = mapStringToEndCapStyle(conf.getString(BufferAnalyst.endCapStyle, "CAP_ROUND"))
      bufferAnalystType match {
        case "Buffer" =>
          createBuffer(rdd, BufferParams(quadrantSegments, endCapStyle), distances(0).toDouble)
        case "MultiBuffer" =>
          createMultiBuffer(rdd, BufferParams(quadrantSegments, endCapStyle), distances.map(_.toDouble))
        case "LineOneSideBuffer" =>
          createLineOneSideBuffer(rdd, BufferParams(quadrantSegments, endCapStyle), distances(0).toDouble)
        case _ => throw new Exception("bufferAnalystType is not supported")
      }
    }

    /**
     * Compute kernel density over the input geometries.
     *
     * @param opts kernel density options
     * @param needAttribute attribute used for the density value
     */
    def kernelDensityAnalyst(opts: STOptions, needAttribute: String): SpatialRDD = {
      val resolution = opts.getDouble(KernelDensityAnalyst.resolution, 1.0)
      val searchRadius = opts.getDouble(KernelDensityAnalyst.searchRadius, 1.0)
      KernelDensityAnalyst.calculateDensity(KernelDensityEstimationParams(resolution, searchRadius), rdd, needAttribute)
    }

    /**
     * Clip vector features against a polygon.
     *
     * @param clipWindow clipping polygon
     * @param opts clipping options
     */
    def vectorClip(clipWindow: Polygon, opts: STOptions): SpatialRDD = {
      val insideValue: Boolean = opts.getBoolean(inside, true)
      VectorClip.vectorClipRDD(rdd, clipWindow, insideValue)
    }

    /**
     * Apply an overlay operation to two vector datasets.
     *
     * @param spatialRDD the second vector dataset
     * @param opts overlay options
     */
    def overlayAnalyst(spatialRDD: SpatialRDD, opts: STOptions): SpatialRDD = {
      val overlayParams = opts.getString(OverlayAnalyst.Type, "INTERSECTION")
      OverlayAnalyst.Overlay(rdd, spatialRDD, overlayParams)
    }

    /**
     * Validate topology inside this dataset or against another dataset.
     *
     * @param opts topology options
     * @param spatialRDD optional comparison dataset
     */
    def topologyValidator(opts: STOptions, spatialRDD: Option[SpatialRDD] = None): SpatialRDD = {
      val topologyValidatorType = getTopologyValidatorType(opts.getString(TopologyValidator.Type, "REGION_NO_SELF_INTERSECTION"))
      spatialRDD match {
        case Some(spatial) =>
          TopologyValidator.TopologyCheckBetweenDataset(rdd, spatial, topologyValidatorType)
        case None =>
          TopologyValidator.TopologyCheckInsideDataset(rdd, topologyValidatorType)
      }
    }

    /**
     * Compute zonal statistics.
     *
     * @param zones zone geometries
     * @param needAttributes attributes to aggregate
     * @param opts statistics options
     */
    def zonalAnalyst(zones: Array[Geometry], needAttributes: Array[String], opts: STOptions): SpatialRDD = {
      val statisticalType = opts.getArray(ZonalAnalyst.statisticalType, Array("SUM", "AVG", "MAX", "MIN", "COUNT", "MEAN"))
      ZonalAnalyst.zonalAnalyst(rdd, zones, needAttributes, statisticalType)
    }

    /**
     * Compute origin-destination endpoint statistics.
     *
     * @param range origin and destination region pair
     * @param needAttributes attributes to aggregate
     * @param opts statistics options
     */
    def odAnalyst(range: (Geometry, Geometry), needAttributes: Array[String], opts: STOptions): SpatialRDD = {
      val statisticTypes = opts.getArray(ODAnalyst.statisticalType, Array("MAX", "MIN", "SUM", "RECORDCOUNT", "AVERAGE", "VARIANCE", "STDDEVIATION")).map(ODAnalystStatisticalType.withName)
      rdd.sparkContext.parallelize(Seq(ODAnalyst.odAnalyst(rdd, range, needAttributes, statisticTypes).toIFeature))
    }

    /**
     * Build deterministic time-ordered trajectory segments from point features.
     *
     * @param groupField optional attribute that groups points into separate trajectories
     * @param timeField timestamp, epoch-microsecond Long, or ISO-8601 string attribute
     * @param maxGapMillis maximum allowed time gap inside one segment
     */
    def buildTrajectorySegments(groupField: String, timeField: String,
                                maxGapMillis: Long = Long.MaxValue): SpatialRDD =
      TimedTrajectory.buildTrajectorySegments(rdd, groupField, timeField, maxGapMillis)

    /**
     * Cluster geometries with DBSCAN.
     *
     * @param eps neighborhood radius
     * @param minPoints minimum cluster size
     * @param maxPointsPerPartition maximum points per local partition
     * @param dimension clustering dimensionality
     */
    def dbscanCluster(eps: Double, minPoints: Int, maxPointsPerPartition: Int, dimension: Int): SpatialRDD = {
      DBSCANCluster.toSpatial(rdd, eps, minPoints, maxPointsPerPartition, dimension)
    }

    /**
     * Cluster geometries with k-means.
     *
     * @param numClusters requested cluster count
     * @param numIterations number of training iterations
     * @param dimension clustering dimensionality
     */
    def kmeansCluster(numClusters: Int, numIterations: Int, dimension: Int): SpatialRDD = {
      KmeansCluster.toSpatialRDD(rdd, numClusters, numIterations, dimension)
    }

  }
}

object AnalystMixin extends AnalystMixin
