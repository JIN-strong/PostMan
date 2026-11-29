
package org.apache.spark.sql.execution.datasources.parquet.geoparquet.parquet

import org.apache.spark.sql.execution.datasources.FileFormat
import org.apache.spark.sql.sources.DataSourceRegister

/**
  * Trait of GeoParquetFileFormat defines a method for spatial predicate push down. The actual implementations
  * of GeoParquetFileFormat are in the sql/spark-3.x submodule for specific Spark minor versions.
  */
trait GeoParquetFileFormatBase extends FileFormat with DataSourceRegister {

  override def shortName(): String = "geoparquet"

  /**
    * Create a new GeoParquetFileFormat object with specified spatialFilter
    * @param spatialFilter spatial filter pushed down to GeoParquetFileFormat
    * @return a new GeoParquetFileFormat object
    */
  def withSpatialPredicates(spatialFilter: GeoParquetSpatialFilter): GeoParquetFileFormatBase
}
