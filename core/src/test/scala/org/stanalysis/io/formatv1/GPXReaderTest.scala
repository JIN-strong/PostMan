
package org.stanalysis.io.formatv1

import org.stanalysis.common.util.STOptions
import org.stanalysis.io.formatv1.function.FeatureReader
import org.stanalysis.io.formatv1.gpx.GPXReader
import org.apache.hadoop.fs.Path
import org.apache.hadoop.mapreduce.lib.input.FileSplit
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.scalatest.FunSuite

import java.util.Calendar



class GPXReaderTest extends FunSuite with ScalaSparkTest {

  test("ReadSample") {
    val inputPath = new Path(makeFileCopy("/io/001005279.gpx").getPath)
    val gpxReader: FeatureReader = new GPXReader()
    val fileSystem = inputPath.getFileSystem(sparkContext.hadoopConfiguration)
    gpxReader.initialize(new FileSplit(inputPath, 0, fileSystem.getFileStatus(inputPath).getLen, null),
      new STOptions())
    var count = 0
    while (gpxReader.nextKeyValue()) {
      count += 1
      val feature = gpxReader.getCurrentValue
      assert(feature.getGeometry.getGeometryType == "Point")
      if (count == 1) {
        // Check first record
        assert(feature.length == 8)
        assert(feature.getAs[Double]("ele") == 188.92)
        assert(feature.getAs[String]("filename") == inputPath.getName)
        assert(feature.getAs[Int]("tracknumber") == 0)
        assert(feature.getAs[String]("trackname") == "Track 0")
        assert(feature.getAs[Int]("segmentnumber") == 0)
        val timestamp = feature.getAs("time").asInstanceOf[Calendar]
        assert(timestamp.get(Calendar.DAY_OF_MONTH) == 8)
        assert(timestamp.get(Calendar.YEAR) == 2011)
        assert(timestamp.get(Calendar.SECOND) == 20)
      } else if (count == 23) {
        // Last record should not have time but it should still have seven attributes (time will be null)
        assert(feature.length == 8)
        assert(feature.getAs[String]("time") == null)
      }
    }
    assert(count == 23)
    gpxReader.close
  }

  test("ReadMultitrackOneSplit") {
    val inputPath = new Path(makeFileCopy("/io/multitrack.gpx").getPath)
    val gpxReader: FeatureReader = new GPXReader()
    val fileSystem = inputPath.getFileSystem(sparkContext.hadoopConfiguration)
    gpxReader.initialize(new FileSplit(inputPath, 0, fileSystem.getFileStatus(inputPath).getLen, null),
      new STOptions())
    var pointCount = 0
    var lastTrackNumber = -1
    var trackCount = 0
    var lastSegmentNumber = -1
    var segmentCount = 0
    while (gpxReader.nextKeyValue()) {
      pointCount += 1
      val feature = gpxReader.getCurrentValue
      assert(feature.getGeometry.getGeometryType == "Point")
      if (feature.getAs("tracknumber") != lastTrackNumber) {
        trackCount += 1
        lastTrackNumber = feature.getAs("tracknumber").asInstanceOf[Int]
      }
      if (feature.getAs("segmentnumber") != lastSegmentNumber) {
        segmentCount += 1
        lastSegmentNumber = feature.getAs("segmentnumber").asInstanceOf[Int]
      }
    }
    assert(pointCount == 23)
    assert(trackCount == 2)
    assert(segmentCount == 3)

    gpxReader.close
  }
}
