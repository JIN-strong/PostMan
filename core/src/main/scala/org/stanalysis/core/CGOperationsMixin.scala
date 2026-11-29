
package org.stanalysis.core

import org.stanalysis.core.partitioner.SpatialPartitioner
import org.stanalysis.core.spatialType.{EnvelopeNDLite, GeometryHelper, IFeature}
import org.stanalysis.core.statistics._
import org.stanalysis.core.utils.Reprojector
import org.stanalysis.core.utils.Reprojector.TransformationInfo
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.apache.spark.st_analysis.CRSServer
import org.opengis.referencing.crs.CoordinateReferenceSystem

trait CGOperationsMixin {

  /**
   * Additional functions for SpatialRDD
   * @param rdd the underlying RDD
   */
  implicit class RDDCGOperations(rdd: SpatialRDD) {
    /**
     * Tells whether a SpatialRDD is partitioned using any spatial partitioner or not
     * @return {@code true} if the RDD is partitioned using any spatial partitioner
     */
    def isSpatiallyPartitioned: Boolean =
      rdd.partitioner.isDefined && rdd.partitioner.get.isInstanceOf[SpatialPartitioner]

    /**
     * If this RDD is spatially partitioned, returns the spatial partitioner associated with it
     * @return
     */
    def getSpatialPartitioner: SpatialPartitioner = {
      require(rdd.isSpatiallyPartitioned)
      rdd.partitioner.get.asInstanceOf[SpatialPartitioner]
    }

    /**
     * Compute the geometric summary of a set of features which includes size (in bytes), number of records,
     * number of points, number of non empty geometries, average side length (width and height), and the geometry type.
     *
     * @return the computed summaries
     */
    def summary: Summary = Summary.getOrCompute(rdd)

    /**
     * Computes an Euler histogram that works better for geometries with extents, i.e., envelopes,
     * which calculates the number of records in each cell
     *
     * @param histogramSize the size of the histogram as the number of partitions along each dimension
     * @param prefixSum     compute the prefix sum on the result to speed up range tests
     * @return the created histogram
     */
    def eulerHistogramCount(histogramSize: Array[Int], prefixSum: Boolean = false): AbstractHistogram =
      rdd.eulerHistogramSize(histogramSize, prefixSum, _ => 1)

    /**
     * Computes an Euler histogram that works better for geometries with extents, i.e., envelopes,
     * which calculates the total size of features in each cell
     *
     * @param histogramSize the size of the histogram as the number of partitions along each dimension
     * @param prefixSum     compute the prefix sum on the result to speed up range tests
     * @return the created histogram
     */
    def eulerHistogramSize(histogramSize: Array[Int], prefixSum: Boolean = false,
                           sizeFunction: IFeature => Int = _.getStorageSize): AbstractHistogram = {
      val histogram = HistogramOP.computeHistogram(rdd, sizeFunction, HistogramOP.TwoPass,
        HistogramOP.EulerHistogram, histogramSize:_*)
      if (prefixSum)
        new PrefixEulerHistogram2D(histogram.asInstanceOf[EulerHistogram2D])
      else
        histogram
    }

    /**
     * Finds the spatial reference ID (SRID) of the geometries in this RDD
     * @return the SRID of the RDD or zero if unknown
     */
    def getSRID: Int = rdd.first().getGeometry.getSRID

    /**
     * Returns the coordinate reference system (CRS) of the geometries in this RDD
     * @return
     */
    def getCRS: CoordinateReferenceSystem = CRSServer.sridToCRS(getSRID)

    /**
     * Reproject the geometries in the given RDD to from the source CRS to the target CRS
     * @param sourceCRS the course coordinate reference system (CRS). The function will assume that all geometries
     *                  in this RDD are in the sourceCRS
     * @param targetCRS the target coordinate reference system (CRS). The returned RDD will have all geometries
     *                  in the targetCRS
     * @return the RDD that contains the converted geometries
     */
    def reproject(sourceCRS: CoordinateReferenceSystem, targetCRS: CoordinateReferenceSystem): SpatialRDD = {
      if (sourceCRS == targetCRS) {
        rdd
      } else {
        val transform: TransformationInfo = Reprojector.findTransformationInfo(sourceCRS, targetCRS)
        Reprojector.reprojectRDD(rdd, transform)
      }
    }

    /**
     * Reprojects the geometries from the source projection to the target projection
     * @param sourceSRID the spatial reference identifier for the source projection.
     * @param targetSRID the spatial reference identifier for the target projection.
     * @return a new spatial RDD that contains the transformed geometries
     */
    protected def reproject(sourceSRID: Int, targetSRID: Int): SpatialRDD = {
      if (sourceSRID == targetSRID) {
        rdd
      } else {
        val transform: TransformationInfo = Reprojector.findTransformationInfo(sourceSRID, targetSRID)
        Reprojector.reprojectRDD(rdd, transform)
      }
    }

    /**
     * Reprojects the geometries in this SpatialRDD to the target CRS.
     * @param targetCRS the target coordinate reference system
     * @return a new RDD after geometries are transformed
     */
    def reproject(targetCRS: CoordinateReferenceSystem): SpatialRDD = {
      // For efficiency, the MathTransform is created once here and serialized to all worker nodes
      // We assume that all geometries in the RDD have the same SRID which is generally true
      val sourceCRS = CRSServer.sridToCRS(rdd.first().getGeometry.getSRID)
      rdd.reproject(sourceCRS, targetCRS)
    }

    /**
     * Reprojects all geometries in this RDD to the target projection defined by targetSRID
     * @param targetSRID the spatial reference identifier of the target projection
     * @return a new RDD that contains the same features with reprojected geometries.
     */
    def reproject(targetSRID: Int): SpatialRDD = {
      val sourceSRID = rdd.first().getGeometry.getSRID
      reproject(sourceSRID, targetSRID)
    }
  }

  /**
   * Additional for arrays of features
   * @param records an array of features
   */
  implicit class TraversableSpatialFunctions(records: Array[_ <: IFeature]) {
    def mbr : EnvelopeNDLite = {
      val iterator = records.iterator
      if (!iterator.hasNext)
        return new EnvelopeNDLite(2)
      val firstRecord = iterator.next()
      val allMBR = new EnvelopeNDLite(GeometryHelper.getCoordinateDimension(firstRecord.getGeometry))
      allMBR.merge(firstRecord.getGeometry)
      while (iterator.hasNext) {
        allMBR.merge(iterator.next().getGeometry)
      }
      allMBR
    }
  }

  implicit class TraversableSpatialFunctions2(records: TraversableOnce[_ <: IFeature]) {
    def summary: Summary = {
      val _summary = new Summary
      for (record <- records) {
        if (_summary.getCoordinateDimension == 0)
          _summary.setCoordinateDimension(GeometryHelper.getCoordinateDimension(record.getGeometry))
        _summary.expandToGeometryWithSize(record.getGeometry, record.getStorageSize)
      }
      _summary
    }
  }
}

object CGOperationsMixin extends CGOperationsMixin