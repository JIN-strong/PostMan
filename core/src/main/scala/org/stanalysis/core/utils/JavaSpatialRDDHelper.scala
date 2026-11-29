
package org.stanalysis.core.utils

import org.stanalysis.cli.SpatialJoin
import org.stanalysis.common.util.STOptions
import org.stanalysis.core.operations.SpatialJoinAlgorithms
import org.stanalysis.core.spatialType.{Feature, IFeature}
import org.stanalysis.core.statistics.Summary
import org.stanalysis.core.utils.Reprojector.TransformationInfo
import org.stanalysis.core.utils.SpatialDataTypes.JavaSpatialRDD
import org.apache.spark.api.java.JavaPairRDD
import org.opengis.referencing.crs.CoordinateReferenceSystem

/**
 * Helper functions for JavaSpatialRDD
 */
object JavaSpatialRDDHelper {

  /**
   * Tells whether a GeometryRDD is partitioned using any spatial partitioner or not
   * @return {@code true} if the RDD is partitioned using any spatial partitioner
   */
  def isSpatiallyPartitioned(rdd: JavaSpatialRDD): Boolean = rdd.rdd.isSpatiallyPartitioned

  /**
   * Save features as a shapefile
   *
   * @param filename the output filename
   */
  def saveAsShapefile(rdd: JavaSpatialRDD, filename: String): Unit = rdd.rdd.saveAsShapefile(filename)

  /**
   * Save features in GeoJSON format
   * @param filename the output filename
   */
  def saveAsGeoJSON(rdd: JavaSpatialRDD, filename: String): Unit = rdd.rdd.saveAsGeoJSON(filename)

  /**
   * Save features to a CSV or text-delimited file. This method should be used only for point features.
   * @param filename the name of the output file
   * @param xColumn the index of the column that contains the x-coordinate in the output file
   * @param yColumn the index of the column that contains the y-coordinate in the output file
   * @param delimiter the delimiter in the output file, comma by default
   * @param header whether to write a header line, true by default
   */
  def saveAsCSVPoints(rdd: JavaSpatialRDD, filename: String, xColumn: Int, yColumn: Int, delimiter: Char,
                      header: Boolean): Unit =
    rdd.rdd.saveAsCSVPoints(filename, xColumn, yColumn, delimiter, header)

  /**
   * Save features to a CSV file where the geometry is encoded in WKT format
   * @param filename the name of the output file
   * @param wktColumn the index of the column that contains the WKT attribute
   * @param delimiter the delimiter between attributes, tab by default
   * @param header whether to write a header line or not, true by default
   */
  def saveAsWKTFile(rdd: JavaSpatialRDD, filename: String, wktColumn: Int, delimiter: Char, header: Boolean): Unit =
    rdd.rdd.saveAsWKTFile(filename, wktColumn, delimiter, header)

  /**
   * Save features in KML format
   * @param filename the name of the output file
   */
  def saveAsKML(rdd: JavaSpatialRDD, filename: String): Unit = rdd.rdd.saveAsKML(filename)

  /**
   * Write this RDD as a spatial file with the given format and additional options
   * @param filename the output file name
   * @param oformat the output file format (short name)
   * @param opts additional user options
   */
  def writeSpatialFile(rdd: JavaSpatialRDD, filename: String, oformat: String, opts: STOptions): Unit =
    rdd.rdd.writeSpatialFile(filename, oformat, opts)

  /**
   * Write this RDD as a spatial file with the given format and additional options
   * @param filename the output file name
   * @param oformat the output file format (short name)
   */
  def writeSpatialFile(rdd: JavaSpatialRDD, filename: String, oformat: String): Unit =
    rdd.rdd.writeSpatialFile(filename, oformat, new STOptions())

  def reproject(rdd: JavaSpatialRDD, targetCRS: CoordinateReferenceSystem): JavaSpatialRDD = {
    val transformationInfo: TransformationInfo = Reprojector.findTransformationInfo(
      rdd.first().getGeometry.getSRID, targetCRS)
    rdd.map(f => {
      var g = f.getGeometry
      g = Reprojector.reprojectGeometry(g, transformationInfo)
      Feature.create(f, g)
    })
  }




  /**
   * Performs a spatial join between two Spatial RDDs and returns a [[JavaPairRDD]] with matching features
   * @param rdd1 the first RDD to join
   * @param rdd2 the second RDD to join
   * @param predicate the predicate that matches two features from the two inputs
   * @param algorithm the distributed algorithm used to join the two inputs
   * @return a [[JavaPairRDD]] with matching pairs of features.
   */
  def spatialJoin(rdd1: JavaSpatialRDD, rdd2: JavaSpatialRDD,
                 predicate: SpatialJoinAlgorithms.ESJPredicate,
                 algorithm: SpatialJoinAlgorithms.ESJDistributedAlgorithm): JavaPairRDD[IFeature, IFeature] =
    SpatialJoin.spatialJoin(rdd1, rdd2, predicate, algorithm, null, new STOptions())

  /**
   * Performs a spatial join between two Spatial RDDs and returns a [[JavaPairRDD]] with intersecting
   * (non-disjoint) features.
   * @param rdd1 the first RDD to join
   * @param rdd2 the second RDD to join
   */
  def spatialJoin(rdd1: JavaSpatialRDD, rdd2: JavaSpatialRDD): JavaPairRDD[IFeature, IFeature] =
    spatialJoin(rdd1, rdd2, SpatialJoinAlgorithms.ESJPredicate.Intersects,
      SpatialJoinAlgorithms.ESJDistributedAlgorithm.PBSM)

  /**
   * Compute the geometric summary of the given RDD
   * @param rdd the spatial RDD to compute its summary
   * @return the summary of the given RDD
   */
  def summary(rdd: JavaSpatialRDD): Summary = rdd.rdd.summary



}
