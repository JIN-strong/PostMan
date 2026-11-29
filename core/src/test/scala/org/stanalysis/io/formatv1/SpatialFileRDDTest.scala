
package org.stanalysis.io.formatv1

import org.stanalysis.common.util.STOptions
import org.stanalysis.core.partitioner.SpatialPartitioner
import org.stanalysis.io.FakeScalaReader
import org.stanalysis.io.formatv1.csv.CSVFeatureReader
import org.stanalysis.io.formatv1.function.SpatialFileRDD
import org.stanalysis.io.formatv1.function.SpatialFileRDD.FilePartition
import org.stanalysis.io.formatv1.shapefile.ShapefileFeatureReader
import org.apache.spark.st_analysis.utils.SpatialTest
import org.scalatest.FunSuite

import java.io.{File, FileOutputStream}
import java.util

class SpatialFileRDDTest extends FunSuite with SpatialTest {

  test("Should not skip hidden files if explicitly specified") {
    //    val csvPath = new File(scratchDir, "_temp.csv")
    //    copyResource("/io/test_wkt.csv", csvPath)
    //    val features = new SpatialFileRDD(sparkContext, csvPath.getPath,
    //      Seq(SpatialFileRDD.InputFormat -> "wkt(1)", CSVFeatureReader.SkipHeader -> true,
    //        CSVFeatureReader.FieldSeparator -> '\t'))
    //    assert(features.count == 2)

    //    val csvPath = new File(scratchDir, "_temp.csv")
    //    copyResource("/io/test_wkt.csv", csvPath)

    //    val opts = new STOptions(true)
    //    opts.set(SpatialFileRDD.InputFormat, "geojson")
    //    opts.set(IndexHelper.PartitionerType, "rstree")
    //    opts.set(IndexHelper.BalancedPartitioning, false)
    //    opts.set(SpatialWriter.OverwriteOutput, "true")
    //    val path ="data/tt/Tweets.geojson";
    //    val path1 = "data/ttp"
    ////    IndexHelper.saveIndex2(partitionedFeatures, path1, Seq(SpatialFileRDD.InputFormat -> "geojson"))
    //    Partition.run(opts, Array[String](path), Array[String](path1), sparkContext)

    //    assert(features.count == 2)

    val df = sparkSession.read.format("avro").load("data/avro.avro")
    df.show(4)
  }

  test("Should read CSV files") {
    val csvPath = makeFileCopy("/io/test_wkt.csv")
    val features = new SpatialFileRDD(sparkContext, csvPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "wkt(1)", CSVFeatureReader.SkipHeader -> true,
        CSVFeatureReader.FieldSeparator -> '\t'))
    assert(features.count() == 2)
  }

  test("passed options should override other options") {
    val csvPath = makeFileCopy("/io/test_wkt.csv")
    sparkContext.hadoopConfiguration.set("iformat", "error")
    val features = new SpatialFileRDD(sparkContext, csvPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "wkt(1)", CSVFeatureReader.SkipHeader -> true,
        CSVFeatureReader.FieldSeparator -> '\t'))
    assert(features.count() == 2)
  }

  test("duplicate avoidance with no range query") {
    // Read a disjoint partitioned file and make sure that duplicate records are not repeated
    val indexPath = makeDirCopy("/io/test_index")
    val features = new SpatialFileRDD(sparkContext, indexPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "envelopek(2)", CSVFeatureReader.FieldSeparator -> ','))
    assert(features.count() == 3)
  }

  test("Skip duplicate avoidance") {
    // Read a partitioned file with repeated records and make sure that the repeated record gets read twice
    val indexPath = makeDirCopy("/io/test_index")
    val features = new SpatialFileRDD(sparkContext, indexPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "envelopek(2)", CSVFeatureReader.FieldSeparator -> ','))
    SpatialFileRDD.skipDuplicateAvoidance(features)
    assert(features.count() == 4)
  }

  test("recursive processing") {
    val filePath = new File(scratchDir, "dir")
    val csvPath = new File(filePath, "subdir/deeper/tree/temp.csv")
    copyResource("/io/test_points.csv", csvPath)
    val features = new SpatialFileRDD(sparkContext, csvPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "point(1,2)", CSVFeatureReader.FieldSeparator -> ',',
        CSVFeatureReader.SkipHeader -> true, SpatialFileRDD.Recursive -> true))
    assert(features.count() == 2)
  }

  test("read multiple input paths") {
    val input1: File = makeResourceCopy("/io/usa-major-highways")
    val input2: File = makeResourceCopy("/io/usa-major-cities")
    val partitions = SpatialFileRDD.createPartitions(input1.getPath + "," + input2.getPath,
      "iformat" -> "shapefile", sparkContext.hadoopConfiguration)
    assert(partitions.length == 2)
  }

  test("recursive with shapefile") {
    val filePath = new File(scratchDir, "dir")
    val shpPath = new File(filePath, "subdir/deeper/tree/usa-major-cities")
    makeResourceCopy("/io/usa-major-cities", shpPath)

    val features = new SpatialFileRDD(sparkContext, shpPath.getPath, SpatialFileRDD.InputFormat -> "shapefile")
    assert(features.getNumPartitions == 1)
    assert(features.partitions(0).asInstanceOf[FilePartition].path.endsWith("usa-major-cities.shp"))
  }

  test("Read CSV points") {
    val csvPath = makeFileCopy("/io/test_points.csv")
    val features = new SpatialFileRDD(sparkContext, csvPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "point(1,2)", CSVFeatureReader.SkipHeader -> true,
        CSVFeatureReader.FieldSeparator -> ','))
    assert(features.count() == 2)
  }

  test("Read shapefile") {
    val shpPath = makeFileCopy("/io/usa-major-cities/usa-major-cities.shp")
    val dbfPath = makeFileCopy("/io/usa-major-cities/usa-major-cities.dbf")
    val features = new SpatialFileRDD(sparkContext, shpPath.getPath, SpatialFileRDD.InputFormat -> "shapefile")
    assert(features.count() == 120)
  }

  test("Read shapefile from directory") {
    val shpPath = makeDirCopy("/io/usa-major-cities")
    val features = new SpatialFileRDD(sparkContext, shpPath.getPath, SpatialFileRDD.InputFormat -> "shapefile")
    assert(features.count() == 120)
  }

  test("Read many shapefiles from directory") {
    val inputPath = new File(scratchDir, "temp")
    inputPath.mkdir()
    copyResource("/io/usa-major-cities/usa-major-cities.shp", new File(inputPath, "temp.shp"))
    copyResource("/io/usa-major-cities/usa-major-cities.dbf", new File(inputPath, "temp.dbf"))
    copyResource("/io/usa-major-cities/usa-major-cities.shp", new File(inputPath, "temp2.shp"))
    copyResource("/io/usa-major-cities/usa-major-cities.dbf", new File(inputPath, "temp2.dbf"))

    val features = new SpatialFileRDD(sparkContext, inputPath.getPath, SpatialFileRDD.InputFormat -> "shapefile")
    assert(features.count() == 120 * 2)
  }

  test("Should generate splits from master file") {
    // Create a directory with a master file and some data files
    // Make sure that getSplits method will be limited to what is listed in the master file
    val indexPath = new File(scratchDir, "index")
    val masterFilePath = new File(indexPath, "_master.heap")
    copyResource("/io/test.partitions", masterFilePath)
    // Create fake files
    for (partitionID <- 0 until 45) {
      val out = new FileOutputStream(new File(indexPath, f"part-$partitionID%05d"))
      out.write(1)
      out.close()
    }

    val features = new SpatialFileRDD(sparkContext, indexPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "point", SpatialFileRDD.SplitFiles -> false))
    assert(features.getNumPartitions == 44)
  }

  test("Should work with a trailing slash") {
    // Create a directory with a master file and some data files
    // Make sure that getSplits method will be limited to what is listed in the master file
    val indexPath = new File(scratchDir, "index")
    val masterFilePath = new File(indexPath, "_master.heap")
    copyResource("/io/test.partitions", masterFilePath)
    // Create fake files
    for (partitionID <- 0 until 45) {
      val out = new FileOutputStream(new File(indexPath, f"part-$partitionID%05d"))
      out.write(1)
      out.close()
    }

    val features = new SpatialFileRDD(sparkContext, indexPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "point", SpatialFileRDD.SplitFiles -> false))
    assert(features.getNumPartitions == 44)
  }

  test("Custom block size") {
    val input = makeFileCopy("/io/test.partitions")
    val features = new SpatialFileRDD(sparkContext, input.getPath,
      Seq(SpatialFileRDD.MaxSplitSize -> 6 * 1024, SpatialFileRDD.InputFormat -> "wkt"))
    assert(features.getNumPartitions == 2)
  }

  test("Should work with compressed shapefiles") {
    // Point to an input directory that has several compressed zip files. Make sure that the records inside these
    // shapefiles will be returned.
    val inputPath = new File(scratchDir, "index")
    inputPath.mkdir()
    copyResource("/io/usa-major-cities.zip", new File(inputPath, "temp1.zip"))
    copyResource("/io/usa-major-cities.zip", new File(inputPath, "temp2.zip"))

    val features = new SpatialFileRDD(sparkContext, inputPath.getPath, SpatialFileRDD.InputFormat -> "shapefile")
    assert(features.count() == 240)
  }

  test("should not split zip files") {
    val inputPath = makeFileCopy("/io/usa-major-cities.zip")
    val features = new SpatialFileRDD(sparkContext, inputPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "shapefile", SpatialFileRDD.MinSplitSize -> 1024,
        SpatialFileRDD.MaxSplitSize -> 2 * 1024))
    assert(features.getNumPartitions == 1)
  }

  test("Should throw exception for wrong formats") {
    val inputPath = makeFileCopy("/io/usa-major-cities.zip")
    var errorRaised: Boolean = false
    try {
      new SpatialFileRDD(sparkContext, inputPath.getPath, SpatialFileRDD.InputFormat -> "point(1,2)")
    } catch {
      case _: Throwable => errorRaised = true
    }
    assert(!errorRaised, "No error should be raised")

    // An invalid input should raise an exception
    errorRaised = false
    try {
      val features = new SpatialFileRDD(sparkContext, inputPath.getPath, SpatialFileRDD.InputFormat -> "errrr")
      assert(features.featureReaderClass == null)
    } catch {
      case _: Throwable => errorRaised = true
    }
    assert(errorRaised, "An error should be raised")

    // A correction for slight typos should be reported in the error message
    errorRaised = false
    try {
      val features = new SpatialFileRDD(sparkContext, inputPath.getPath, SpatialFileRDD.InputFormat -> "piont")
      assert(features.featureReaderClass == null)
    } catch {
      case e: Throwable =>
        errorRaised = true
        assert(e.getMessage.contains("point"), "The error message should suggest a correction")
    }
    assert(errorRaised, "An error should be raised")

    // Suggest a correct when extra parameters are added
    errorRaised = false
    try {
      val features = new SpatialFileRDD(sparkContext, inputPath.getPath, SpatialFileRDD.InputFormat -> "piont(1,2)")
      assert(features.featureReaderClass == null)
    } catch {
      case e: Throwable =>
        errorRaised = true
        assert(e.getMessage.contains("point"), "The error message should suggest a correction")
    }
    assert(errorRaised, "An error should be raised")
  }

  test("Detect the input") {
    // A shapefile is detected from the file extension without opening the file
    var inputPath = new File(scratchDir, "input.shp")
    inputPath.createNewFile()
    var features = new SpatialFileRDD(sparkContext, inputPath.getPath)
    assert(features.featureReaderClass == classOf[ShapefileFeatureReader])

    // Test a case of unsupported file
    inputPath = new File(scratchDir, "input.xxx")
    inputPath.createNewFile()
    var errorRaised = false
    try {
      features = new SpatialFileRDD(sparkContext, inputPath.getPath)
      assert(features.featureReaderClass == null)
    } catch {
      case _: Throwable => errorRaised = true
    }
    assert(errorRaised, "Error should be raised for an input that cannot be auto-detected")

    // Test auto detection when the input path points to a directory
    inputPath = makeResourceCopy("/io/usa-major-cities")
    features = new SpatialFileRDD(sparkContext, inputPath.getPath)
    assertResult(classOf[ShapefileFeatureReader])(features.featureReaderClass)
  }

  test("Add dependent classes with one input format") {
    val input = makeFileCopy("/io/test_wkt.csv")
    val features = new SpatialFileRDD(sparkContext, input.getPath, SpatialFileRDD.InputFormat -> "wkt")
    val dependentClasses: util.Stack[Class[_]] = new util.Stack[Class[_]]
    val opts: STOptions = SpatialFileRDD.InputFormat -> "wkt"
    SpatialFileRDD.addDependentClasses(opts, dependentClasses)
    assert(dependentClasses.size() == 1)
  }

  test("Read master file with custom quotes") {
    val indexPath = makeDirCopy("/io/test_index")
    val features = new SpatialFileRDD(sparkContext, indexPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "envelopek(2)", CSVFeatureReader.FieldSeparator -> ',',
        CSVFeatureReader.QuoteCharacters -> "\"\""))
    assert(features.count() == 3)
  }

  test("Should create a partitioned dataset from a master file") {
    val indexPath = locateResource("/io/test_index")
    val features = new SpatialFileRDD(sparkContext, indexPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "envelopek(2)", CSVFeatureReader.FieldSeparator -> ','))
    assert(features.partitioner.isDefined)
    assert(features.partitioner.get.isInstanceOf[SpatialPartitioner])
    assert(features.partitioner.get.numPartitions == 2)
  }

  test("filter by pattern") {
    val input = new File(scratchDir, "temp")
    input.mkdir()
    copyResource("/io/test_wkt.csv", new File(input, "file1.xyz"))
    copyResource("/io/test_wkt.csv", new File(input, "file2.xyz"))
    copyResource("/io/test_wkt.csv", new File(input, "file3.xz"))
    copyResource("/io/test_wkt.csv", new File(input, "file4.abc"))
    val features = new SpatialFileRDD(sparkContext, input.getPath, SpatialFileRDD.InputFormat -> "fakescalareader")
    assert(features.getNumPartitions == 2)
  }

  test("Should work with Scala FeatureReader classes") {
    val inputFile = makeFileCopy("/io/features.geojson")
    val features = new SpatialFileRDD(sparkContext, inputFile.getPath, SpatialFileRDD.InputFormat -> "fakescalareader")
    assert(features.featureReaderClass == classOf[FakeScalaReader])
  }

  test("Should respect split files") {
    val inputFile = makeFileCopy("/io/allfeatures.geojson")
    val features = new SpatialFileRDD(sparkContext, inputFile.getPath,
      Seq(SpatialFileRDD.InputFormat -> "fakescalareader", SpatialFileRDD.MaxSplitSize -> 1024))
    assert(features.getNumPartitions == 1)
  }

  test("Should work with master files with additional columns") {
    val inputPath = makeDirCopy("/io/test_index_with_deleted_records")
    val features = new SpatialFileRDD(sparkContext, inputPath.getPath, SpatialFileRDD.InputFormat -> "wkt")
    assert(features.getNumPartitions == 2)
  }

  test("local read") {
    val inputFile = makeFileCopy("/io/allfeatures.geojson")
    val opts: STOptions = SpatialFileRDD.InputFormat -> "geojson"
    val featureReaderClass = SpatialFileRDD.getFeatureReaderClass(inputFile.getPath, opts)
    val partitions = SpatialFileRDD.createPartitions(inputFile.getPath, opts, sparkContext.hadoopConfiguration)
    var featureCount: Int = 0
    for (partition <- partitions) {
      val features = SpatialFileRDD.readPartition(partition, featureReaderClass, true, opts)
      featureCount += features.length
    }
    assert(featureCount == 7)
  }

  test("use MBR to filter out non-matching partitions") {
    val indexPath = makeDirCopy("/io/test_index")
    val partitions = SpatialFileRDD.createPartitions(indexPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "point(0,1)", CSVFeatureReader.FieldSeparator -> ',',
        SpatialFileRDD.FilterMBR -> "0,0,1,1"), sparkContext.hadoopConfiguration)
    assert(partitions.length == 1)
  }

  test("Read local multiple files") {
    val input = new File(scratchDir, "inputdir")
    input.mkdir()
    copyResource("/io/test_wkt.csv", new File(input, "file1"))
    copyResource("/io/test_wkt.csv", new File(input, "file2"))
    val features = SpatialFileRDD.readLocal(input.getPath, "wkt(1)",
      Seq(CSVFeatureReader.SkipHeader -> true, CSVFeatureReader.FieldSeparator -> '\t'), sparkContext.hadoopConfiguration)
    assert(features.length == 4)
  }


}
