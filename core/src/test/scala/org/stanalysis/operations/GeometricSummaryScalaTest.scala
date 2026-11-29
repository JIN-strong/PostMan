
package org.stanalysis.operations

import org.stanalysis._
import org.stanalysis.cli.GeometricSummary
import org.stanalysis.common.util.STOptions
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.core.statistics.Summary
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.scalatest.FunSuite

import java.io.File



class GeometricSummaryScalaTest extends FunSuite with ScalaSparkTest {

  test("Summary with column names") {
    val inputfile = makeResourceCopy("/spark/test.partitions")
    val opts = new STOptions().set("iformat", "wkt(Geometry)")
      .set("skipheader", true)
      .set("separator", "\t")
    val summary = GeometricSummary.run(opts, Array(inputfile.getPath), null, sparkContext).asInstanceOf[Summary]
    assert(summary.numFeatures == 44)
  }

  test("Summary with input format and no output format") {
    val inputfile = makeResourceCopy("/spark/test.partitions")
    val opts = new STOptions().set("iformat", "wkt(Geometry)")
        .set("skipheader", true)
        .set("separator", "\t")
        .set("oformat", "invalid")
    val summary = GeometricSummary.run(opts, Array(inputfile.getPath), null, sparkContext).asInstanceOf[Summary]
    assert(summary.numFeatures == 44)
  }

  test("Should not read the files if the input is indexed") {
    val inputDir: File = new File(scratchDir, "parks_index")
    makeResourceCopy("/spark/parks_index", inputDir)
    // Add fake (but corrupted) files
    for (i <- 0 to 3) {
      val filename = new File(inputDir, f"part-$i%05d.csv")
      copyResource("/spark/sjoinr.wkt", filename)
    }
    // Now read the file
    val data: SpatialRDD = sparkContext.spatialFile(inputDir.getPath, "wkt")
    val summary = data.summary
    // Summary information should be read from the index not the file
    assertResult(4000)(summary.size)
    assertResult(40)(summary.numFeatures)
  }

  test("Summary should cache the results") {
    val inputfile = new File(scratchDir, "test.partitions")
    copyResource("/spark/test.partitions", inputfile)
    val data: SpatialRDD = sparkContext.spatialFile(inputfile.getPath,
      Seq("skipheader" -> true, "iformat" -> "wkt(Geometry)"))

    val summary1 = data.summary
    // Now delete the file and try again. It should still produce the answer
    inputfile.delete()
    val summary2 = data.summary
    assertResult(44)(summary2.numFeatures)
    var errorRaised = false
    try {
      data.collect()
    } catch {
      case _: Throwable => errorRaised = true
    }
    assertResult(true)(errorRaised)
  }
}
