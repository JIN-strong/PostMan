

package org.apache.spark.sql.execution.datasources.parquet.geoparquet

import org.apache.parquet.io.api.{GroupConverter, RecordMaterializer}
import org.apache.parquet.schema.MessageType
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.datasources.parquet.NoopUpdater
import org.apache.spark.sql.internal.SQLConf.LegacyBehaviorPolicy
import org.apache.spark.sql.types.StructType

import java.time.ZoneId

/**
 * A [[RecordMaterializer]] for Catalyst rows.
 *
 * @param parquetSchema Parquet schema of the records to be read
 * @param catalystSchema Catalyst schema of the rows to be constructed
 * @param schemaConverter A Parquet-Catalyst schema converter that helps initializing row converters
 * @param convertTz the optional time zone to convert to int96 data
 * @param datetimeRebaseSpec the specification of rebasing date/timestamp from Julian to Proleptic
 *                           Gregorian calendar: mode + optional original time zone
 * @param int96RebaseSpec the specification of rebasing INT96 timestamp from Julian to Proleptic
 *                        Gregorian calendar
 */
class GeoParquetRecordMaterializer(
                                    parquetSchema: MessageType,
                                    catalystSchema: StructType,
                                    schemaConverter: GeoParquetToSparkSchemaConverter,
                                    convertTz: Option[ZoneId],
                                    datetimeRebaseMode: LegacyBehaviorPolicy.Value,
                                    int96RebaseMode: LegacyBehaviorPolicy.Value)
  extends RecordMaterializer[InternalRow] {
  private val rootConverter = new GeoParquetRowConverter(
    schemaConverter,
    parquetSchema,
    catalystSchema,
    convertTz,
    datetimeRebaseMode,
    int96RebaseMode,
    NoopUpdater)

  override def getCurrentRecord: InternalRow = rootConverter.currentRecord

  override def getRootConverter: GroupConverter = rootConverter
}
