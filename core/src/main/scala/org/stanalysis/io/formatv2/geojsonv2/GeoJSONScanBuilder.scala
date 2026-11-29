
package org.stanalysis.io.formatv2.geojsonv2

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.read.{Scan, ScanBuilder, SupportsPushDownRequiredColumns}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

case class GeoJSONScanBuilder(sparkSession: SparkSession,
                              files: Array[String],
                              schema: StructType,
                              dataSchema: StructType,
                              options: CaseInsensitiveStringMap)
  extends ScanBuilder with SupportsPushDownRequiredColumns {

  /** The columns needed by this reader */
  var requiredColumns: StructType = StructType(Seq())

  override def build(): Scan =
    GeoJSONScan(sparkSession,
      files,
      dataSchema,
      requiredColumns,
      options)

  override def pruneColumns(requiredSchema: StructType): Unit = this.requiredColumns = requiredSchema
}
