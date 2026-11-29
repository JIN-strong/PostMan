
package org.stanalysis.io.formatv2.shapefilev2

import org.apache.hadoop.fs.FileStatus
import org.apache.hadoop.mapreduce.{Job, TaskAttemptContext}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.datasources.{FileFormat, OutputWriter, OutputWriterFactory}
import org.apache.spark.sql.sources.DataSourceRegister
import org.apache.spark.sql.types.StructType

class ShapefileFormat extends FileFormat with DataSourceRegister {
  override def inferSchema(sparkSession: SparkSession, options: Map[String, String], files: Seq[FileStatus]): Option[StructType] = {
    ???
  }

  override def prepareWrite(sparkSession: SparkSession, job: Job, options: Map[String, String],
                            dataSchema: StructType): OutputWriterFactory = new OutputWriterFactory {
    override def getFileExtension(context: TaskAttemptContext): String = ".zip"

    override def newInstance(path: String, dataSchema: StructType, context: TaskAttemptContext): OutputWriter =
      new ShapefileWriter(path, dataSchema, context)
  }

  override def shortName(): String = "shapefile"
}
