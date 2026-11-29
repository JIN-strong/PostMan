
package org.stanalysis.io.formatv2.gpxv2

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.read.{Scan, ScanBuilder}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

case class GPXScanBuilder(sparkSession: SparkSession,
                          files: Array[String],
                          schema: StructType,
                          dataSchema: StructType,
                          options: CaseInsensitiveStringMap) extends ScanBuilder {

  override def build(): Scan = GPXScan(sparkSession, files, dataSchema, options)
}
