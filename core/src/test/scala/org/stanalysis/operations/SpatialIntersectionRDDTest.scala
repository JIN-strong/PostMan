package org.stanalysis.operations

import org.stanalysis._
import org.stanalysis.operations.query.join.SpatialIntersectionRDD1
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.scalatest.FunSuite

import java.io.{File, FileOutputStream, PrintStream}


class SpatialIntersectionRDDTest extends FunSuite with ScalaSparkTest {
  test("Join complex partitioned files") {
    val parksFile = new File(scratchDir, "parks_index")
    makeResourceCopy("/spark/parks_index", parksFile)
    for (i <- 0 to 3) {
      val fileout = new PrintStream(new FileOutputStream("%s/part-%05d.csv".format(parksFile, i)))
      for (j <- 0 to 9)
        fileout.println("EMPTY\t%093d".format(j))
      fileout.close()
    }
    val lakesFile = makeDirCopy("/spark/lakes_index").getPath
    for (i <- 0 to 4) {
      val fileout = new PrintStream(new FileOutputStream("%s/part-%05d.csv".format(lakesFile, i)))
      for (j <- 0 to 9)
        fileout.println("EMPTY\t%093d".format(j))
      fileout.close()
    }
    val parks = sparkContext.spatialFile(parksFile.getPath, "wkt")
    val lakes = sparkContext.spatialFile(lakesFile, "wkt")
    val joined = new SpatialIntersectionRDD1(parks, lakes)
    assert(joined.getNumPartitions == 6)
    assert(joined.count() == 6)
  }
}
