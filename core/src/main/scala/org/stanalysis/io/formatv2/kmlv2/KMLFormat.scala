
package org.stanalysis.io.formatv2.kmlv2

import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.hadoop.mapreduce.{Job, TaskAttemptContext}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.datasources.{FileFormat, OutputWriter, OutputWriterFactory}
import org.apache.spark.sql.sources.DataSourceRegister
import org.apache.spark.sql.types.StructType

import java.io.OutputStream

class KMLFormat extends FileFormat with DataSourceRegister {
  override def inferSchema(sparkSession: SparkSession, options: Map[String, String], files: Seq[FileStatus]): Option[StructType] = ???

  override def prepareWrite(sparkSession: SparkSession, job: Job, options: Map[String, String],
                            dataSchema: StructType): OutputWriterFactory = new OutputWriterFactory {

    override def getFileExtension(context: TaskAttemptContext): String = ".kml"

    override def newInstance(filepath: String, dataSchema: StructType, context: TaskAttemptContext): OutputWriter = {
      val outPath = new Path(filepath)
      val conf = context.getConfiguration
      val fileSystem = outPath.getFileSystem(conf)
      val out: OutputStream = fileSystem.create(outPath)
      val kmlWriter = new KMLWriter(out, dataSchema)
      new OutputWriter {
        override def write(row: InternalRow): Unit = kmlWriter.write(row)

        override def close(): Unit = kmlWriter.close()

        def path(): String = filepath
      }
    }
  }

  override def shortName(): String = "kml"
}
