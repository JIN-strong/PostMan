
package org.stanalysis.io.formatv2.shapefilev2

import org.apache.spark.sql.internal.SQLConf.buildConf

import java.io.DataInputStream


/**
 * Helper functions for Shapefile reading in Data Source API
 */
object ShapefileHelper {
  val SHAPEFILE_FILTER_PUSHDOWN_ENABLED = buildConf("stanalysis.sql.shapefile.filterPushdown.enabled")
    .doc("When true, enable filter pushdown to Shapefile datasource.")
    .version("0.10.0")
    .booleanConf
    .createWithDefault(false)

  val SHAPEFILE_PARSER_COLUMN_PRUNING = buildConf("stanalysis.sql.shapefile.columnPruning.enabled")
    .internal()
    .doc("If it is set to true, column names of the requested schema are passed to Shapefile parser. " +
      "Other column values can be ignored during parsing even if they are malformed.")
    .version("0.10.0")
    .booleanConf
    .createWithDefault(true)

  /**
   * Read the offsets from a .shx file
   * @param in the input to the .shx file
   * @return array of offsets for the file
   */
  def readSHXFile(in: DataInputStream): Array[Int] = {
    in.skipBytes(24)
    val fileLength: Int = in.readInt()
    val numRecords = (fileLength * 2 - 100) / 8
    // Skip the rest of the header
    in.skipBytes(100 - 24 - 4)
    val offsets = new Array[Int](numRecords)
    for (i <- offsets.indices) {
      offsets(i) = in.readInt() * 2
      in.skipBytes(4)
    }
    offsets
  }

  def numOfRecordsFromSHXFile(in: DataInputStream): Int = {
    in.skipBytes(24)
    val fileLength: Int = in.readInt()
    (fileLength * 2 - 100) / 8
  }
}
