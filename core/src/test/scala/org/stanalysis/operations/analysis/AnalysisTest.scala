package org.stanalysis.operations.analysis


import org.stanalysis.common.util.STOptions
import org.stanalysis.io.formatv1.csv.CSVFeatureReader
import org.stanalysis.io.formatv1.function.SpatialFileRDD
import org.stanalysis.operations.analyst.TopologyValidator.Type
import org.apache.spark.st_analysis.utils.SpatialTest
import org.locationtech.jts.geom.{Coordinate, Envelope, GeometryFactory, Polygon}
import org.scalatest.FunSuite

class AnalysisTest extends FunSuite with SpatialTest {
  test("bufferAnalyst") {
    val csvPath = makeFileCopy("/io/test111.points")
    val features = new SpatialFileRDD(sparkContext, csvPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "point(0,1)", CSVFeatureReader.SkipHeader -> true,
        CSVFeatureReader.FieldSeparator -> ','))
    features.bufferAnalyst(new STOptions()).take(3).foreach(println)
  }

  test("VectorClip") {
    val csvPath = makeFileCopy("/county_small.tsv")
    val features = new SpatialFileRDD(sparkContext, csvPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "wkt(0)", CSVFeatureReader.SkipHeader -> false,
        CSVFeatureReader.FieldSeparator -> '\t'))
    val coordinates = Array(
      new Coordinate(-97.019516, 42.004097),
      new Coordinate(-97.019519, 42.004933),
      new Coordinate(-97.019527, 42.007501),
      new Coordinate(-97.019529, 42.009755),
      new Coordinate(-97.019529, 42.009776),
      new Coordinate(-97.019529, 42.009939),
      new Coordinate(-97.019529, 42.010163),
      new Coordinate(-97.019516, 42.004097)
    )
    val linearRing = new GeometryFactory().createLinearRing(coordinates)
    val polygon = new Polygon(linearRing, null, new GeometryFactory())
    features.vectorClip(polygon, new STOptions()).take(3).foreach(println)
  }

  test("overlayAnalyst") {
    val csvPath1 = makeFileCopy("/io/test111.points")
    val features1 = new SpatialFileRDD(sparkContext, csvPath1.getPath,
      Seq(SpatialFileRDD.InputFormat -> "point(0,1)", CSVFeatureReader.SkipHeader -> true,
        CSVFeatureReader.FieldSeparator -> ','))

    val csvPath2 = makeFileCopy("/county_small.tsv")
    val features2 = new SpatialFileRDD(sparkContext, csvPath2.getPath,
      Seq(SpatialFileRDD.InputFormat -> "wkt(0)", CSVFeatureReader.SkipHeader -> false,
        CSVFeatureReader.FieldSeparator -> '\t'))

    features1.overlayAnalyst(features2, new STOptions()).take(3).foreach(println)
  }

  test("TopologyValidator") {
    val csvPath1 = makeFileCopy("/io/test111.points")
    val features1 = new SpatialFileRDD(sparkContext, csvPath1.getPath,
      Seq(SpatialFileRDD.InputFormat -> "point(0,1)", CSVFeatureReader.SkipHeader -> true,
        CSVFeatureReader.FieldSeparator -> ','))

    val csvPath2 = makeFileCopy("/county_small.tsv")
    val features2 = new SpatialFileRDD(sparkContext, csvPath2.getPath,
      Seq(SpatialFileRDD.InputFormat -> "wkt(0)", CSVFeatureReader.SkipHeader -> false,
        CSVFeatureReader.FieldSeparator -> '\t'))
    features2.topologyValidator(new STOptions(Map(Type -> "REGION_COVERED_BY_REGION")), Some(features2)).take(3).foreach(println)
  }

  test("KernelDensityAnalyst") {
    val csvPath = makeFileCopy("/analyst/arealm-repeat.csv")
    val features = new SpatialFileRDD(sparkContext, csvPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "point(1,2)", CSVFeatureReader.SkipHeader -> true,
        CSVFeatureReader.FieldSeparator -> ','))
    features.kernelDensityAnalyst(new STOptions(), "attr1").take(3).foreach(println)
  }

  test("ZonalAnalyst") {
    val csvPath = makeFileCopy("/analyst/arealm-repeat.csv")
    val features = new SpatialFileRDD(sparkContext, csvPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "point(1,2)", CSVFeatureReader.SkipHeader -> true,
        CSVFeatureReader.FieldSeparator -> ','))
    val coordinates = Array(
      new Coordinate(-88.221102, 32.950671),
      new Coordinate(-88.221102, 32.35078),
      new Coordinate(-87.49702, 32.35078),
      new Coordinate(-87.49702, 32.950671),
      new Coordinate(-88.221102, 32.950671)
    )
    val geometryFactory = new GeometryFactory()
    val rectangle = geometryFactory.createPolygon(coordinates)
    features.zonalAnalyst(Array(rectangle, rectangle), Array("attr1"), new STOptions()).take(3).foreach(println)
  }

  test("OD Analyst") {
    val csvPath = makeFileCopy("/analyst/sampleLines.csv")
    val features = new SpatialFileRDD(sparkContext, csvPath.getPath,
      Seq(SpatialFileRDD.InputFormat -> "wkt(0)", CSVFeatureReader.SkipHeader -> false,
        CSVFeatureReader.FieldSeparator -> '|'))
    val envelope1 = new Envelope(-113.506968, -111.506968, 44.98186, 46.98186)
    val envelope2 = new Envelope(-113.506968, -111.506968, 44.98186, 46.98186)
    val geometryFactory = new GeometryFactory()
    val polygon1 = geometryFactory.toGeometry(envelope1)
    val polygon2 = geometryFactory.toGeometry(envelope2)
    features.odAnalyst((polygon1, polygon2), Array("$1"), new STOptions()).take(3).foreach(println)
  }

}