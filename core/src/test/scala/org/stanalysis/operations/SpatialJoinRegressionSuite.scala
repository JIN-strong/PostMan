package org.stanalysis.operations

import org.apache.spark.{NarrowDependency, SparkConf}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.Row
import org.apache.spark.sql.types.{IntegerType, StructField, StructType}
import org.apache.spark.sql.udt.{GeometryDataType, UdtRegistrator}
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.locationtech.jts.geom.{Envelope, Geometry}
import org.locationtech.jts.io.WKTReader
import org.scalatest.FunSuite
import org.stanalysis._
import org.stanalysis.cli.SpatialJoin
import org.stanalysis.core.operations.SpatialJoinAlgorithms.{ESJDistributedAlgorithm, ESJPredicate}
import org.stanalysis.core.partitioner.GridPartitioner
import org.stanalysis.core.spatialType.{EnvelopeND, EnvelopeNDLite, Feature, GeometryReader, IFeature}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.operations.query.join.{IntersectingPartition, SpatialIntersectionRDD1, SpatialJoinHelper}

import scala.collection.mutable.ArrayBuffer
import scala.util.Random

class SpatialJoinRegressionSuite extends FunSuite with ScalaSparkTest {
  override def additionalSparkConf(conf: SparkConf): Unit = {
    conf.set("spark.default.parallelism", "2")
  }

  private def feature(wkt: String, id: Int): IFeature =
    Feature.append(Feature.create(null, new WKTReader().read(wkt)), id, "id")

  private def records(rows: IFeature*): SpatialRDD = sparkContext.parallelize(rows, 1)

  private def ids(joined: RDD[(IFeature, IFeature)]): Seq[(Int, Int)] =
    joined.collect().map { case (a, b) => (a.getInt(1), b.getInt(1)) }.sorted.toSeq

  private val square = "POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))"

  private def oracle(a: Geometry, b: Geometry, predicate: ESJPredicate): Boolean = predicate match {
    case ESJPredicate.Intersects => a.intersects(b)
    case ESJPredicate.Contains => a.contains(b)
    case ESJPredicate.Covers => a.covers(b)
    case ESJPredicate.Equals => a.equalsTopo(b)
    case ESJPredicate.Overlaps => a.overlaps(b)
    case ESJPredicate.Crosses => a.crosses(b)
    case ESJPredicate.Touches => a.touches(b)
    case ESJPredicate.MBRIntersects => new EnvelopeNDLite().merge(a).intersectsEnvelope(new EnvelopeNDLite().merge(b))
  }

  ESJPredicate.values().foreach { predicate =>
    test(s"distributed $predicate matches the original geometry pair multiset") {
      val left = Seq(feature(square, 1), feature(square, 2), feature(square, 2))
      val right = Seq(feature("POINT (2 1)", 3), feature("POINT (1 1)", 4),
        feature("POLYGON ((2 2, 0 2, 0 0, 2 0, 2 2))", 5),
        feature("POLYGON ((1 1, 1 3, 3 3, 3 1, 1 1))", 6),
        feature("LINESTRING (-1 1, 3 1)", 7), feature("POINT (9 9)", 8))
      val expected = for (a <- left; b <- right if oracle(a.getGeometry, b.getGeometry, predicate))
        yield (a.getInt(1), b.getInt(1))
      assert(expected.nonEmpty)
      assert(ids(records(left: _*).spatialJoin(records(right: _*), predicate, ESJDistributedAlgorithm.BNLJ,
        opts = SpatialJoin.QuadSplitThreshold -> "0")) == expected.sorted)
    }
  }

  test("quad split threshold preserves records intersecting several components") {
    val wkt = "MULTIPOLYGON (((0 0, 0 1, 1 1, 1 0, 0 0)), ((2 0, 2 1, 3 1, 3 0, 2 0)))"
    val left = records(feature(wkt, 1), feature(wkt, 2), feature(wkt, 2))
    val right = records(feature("LINESTRING (-1 0.5, 4 0.5)", 3))
    for (limit <- Seq(0, 5)) {
      val joined = left.spatialJoin(right, ESJPredicate.Intersects, ESJDistributedAlgorithm.BNLJ,
        opts = SpatialJoin.QuadSplitThreshold -> limit.toString)
      assert(ids(joined) == Seq((1, 3), (2, 3), (2, 3)))
      assert(joined.first()._1.getGeometry.equalsTopo(new WKTReader().read(wkt)))
    }
  }

  test("sparse overlap tasks depend on their actual parent indexes") {
    val grid = new GridPartitioner(new EnvelopeNDLite(2, 0, 0, 8, 2), Array(4, 1))
    val cells = records(feature("POINT (1 1)", 1)).spatialPartition(grid)
    val pairs = new SpatialIntersectionRDD1(cells, cells)
    assert(pairs.getNumPartitions == 4)
    for (p <- pairs.partitions.map(_.asInstanceOf[IntersectingPartition])) {
      val parents = pairs.dependencies.map(_.asInstanceOf[NarrowDependency[_]].getParents(p.index))
      assert(parents == Seq(Seq(p.s1.index), Seq(p.s2.index)))
    }
  }

  for (method <- Seq(ESJDistributedAlgorithm.DJ, ESJDistributedAlgorithm.PBSM);
       predicate <- Seq(ESJPredicate.Intersects, ESJPredicate.Touches)) {
    test(s"$method $predicate finds opposite cells and counts edge-line pairs once") {
      val left = Seq(feature("POLYGON ((0 0, 0 4, 2 4, 2 0, 0 0))", 1),
        feature("POLYGON ((0 0, 0 4, 4 4, 4 0, 0 0))", 2))
      val right = Seq(feature("POLYGON ((2 0, 2 4, 4 4, 4 0, 2 0))", 3),
        feature("LINESTRING (2 1, 2 3)", 4), feature("POINT (0 0)", 5))
      val grid = new GridPartitioner(new EnvelopeNDLite(2, 0, 0, 4, 4), Array(2, 2))
      def input(rows: Seq[IFeature]): SpatialRDD =
        if (method == ESJDistributedAlgorithm.DJ) records(rows: _*).spatialPartition(grid) else records(rows: _*)
      val expected = for (a <- left; b <- right if oracle(a.getGeometry, b.getGeometry, predicate))
        yield (a.getInt(1), b.getInt(1))
      assert(ids(input(left).spatialJoin(input(right), predicate, method,
        opts = Seq(SpatialJoin.QuadSplitThreshold -> "0", SpatialJoin.PBSMMultiplier -> "4"))) == expected.sorted)
    }
  }

  test("partition matcher agrees with brute force including points, closed edge candidates, and dense overlap") {
    val random = new Random(7241)
    def boxes = Vector.fill(100) {
      val x = random.nextInt(10)
      val y = random.nextInt(10)
      new EnvelopeNDLite(2, x, y, x + random.nextInt(5), y + random.nextInt(5))
    } ++ Vector.fill(10)(new EnvelopeNDLite(2, 0, 0, 10, 10))
    val a = boxes
    val b = boxes
    val expected = for (i <- a.indices; j <- b.indices if a(i).intersectsEnvelope(b(j))) yield (i, j)
    val actual = ArrayBuffer.empty[(Int, Int)]
    SpatialJoinHelper.planeSweepRectangles(a, b, (i, j) => actual += ((i, j)))
    assert(actual.sorted == expected)
  }

  test("sparse partition matcher prunes disjoint envelopes before exact overlap tests") {
    var comparisons = 0
    val left = (0 until 128).map(i => new EnvelopeNDLite(2, 4*i, 0, 4*i+2, 1) {
      override def intersectsEnvelope(other: EnvelopeNDLite): Boolean = {
        comparisons += 1
        super.intersectsEnvelope(other)
      }
    })
    val right = (0 until 128).map(i => new EnvelopeNDLite(2, 4*i+1, 0, 4*i+3, 1))
    val pairs = ArrayBuffer.empty[(Int, Int)]
    SpatialJoinHelper.planeSweepRectangles(left, right, (i, j) => pairs += ((i, j)))
    assert(pairs.sorted == (0 until 128).map(i => (i, i)))
    info(s"$comparisons exact rectangle tests for 128 sparse matches")
    assert(comparisons <= 256, s"exact comparisons: $comparisons for 128 sparse overlaps")
  }

  test("DataFrame join derives schema and session for matches, empty inputs and no matches") {
    UdtRegistrator.registerAll()
    val session = sparkSession.newSession()
    val schema = StructType(Seq(StructField("id", IntegerType, false), StructField("shape", GeometryDataType)))
    def frame(rows: Row*) = session.createDataFrame(sparkContext.parallelize(rows, 1), schema)
    val a = frame(Row(1, new WKTReader().read("POINT (1 1)")))
    val b = frame(Row(2, new WKTReader().read("POINT (9 9)")))
    for (right <- Seq(frame(), b, a)) {
      val joined = a.spatialJoin(right, ESJPredicate.Intersects, ESJDistributedAlgorithm.BNLJ)
      assert(joined.schema == StructType(schema ++ schema))
      assert(joined.sparkSession eq session)
      assert(joined.count() == (if (right eq a) 1 else 0))
    }
    val attributes = StructType(Seq(StructField("n", IntegerType)))
    val missingGeometry = session.createDataFrame(sparkContext.parallelize(Seq(Row(7)), 1), attributes)
    val result = missingGeometry.spatialJoin(a, ESJPredicate.Intersects, ESJDistributedAlgorithm.BNLJ)
    assert(result.schema == StructType(Seq(StructField("g", GeometryDataType)) ++ attributes ++ schema))
    assert(result.count() == 0)
  }

  test("explicit workload sizing still repartitions large input blocks before BNLJ") {
    val left = records(feature(square, 1), feature(square, 2))
    val right = records(feature(square, 3))
    val result = left.spatialJoin(right, ESJPredicate.Intersects, ESJDistributedAlgorithm.BNLJ,
      opts = SpatialJoin.JoinWorkloadUnit -> "64")
    assert(result.getNumPartitions > 1)
    assert(ids(result) == Seq((1, 3), (2, 3)))
  }

  test("geometry removal preserves attributes before the geometry column") {
    val schema = StructType(Seq(StructField("id", IntegerType), StructField("shape", GeometryDataType)))
    val left = records(new Feature(Array[Any](4, new WKTReader().read(square)), schema))
    val right = records(feature(square, 5))
    val result = left.spatialJoin(right, ESJPredicate.Intersects, ESJDistributedAlgorithm.BNLJ,
      opts = SpatialJoin.RemoveGeometry1 -> "true").first()
    assert(result._1.schema.fieldNames.toSeq == Seq("id"))
    assert(result._1.getInt(0) == 4)
  }

  test("DJ handles a geometry extending outside its non-replicating input cell") {
    val grid = new GridPartitioner(new EnvelopeNDLite(2, 0, 0, 4, 4), Array(4, 1))
    grid.setDisjointPartitions(false)
    val left = records(feature("POLYGON ((0 0, 0 4, 4 4, 4 0, 0 0))", 1)).spatialPartition(grid)
    val right = records(feature("POINT (0.5 2)", 2)).spatialPartition(grid)
    assert(ids(SpatialJoin.spatialJoinDJ(left, right, ESJPredicate.Intersects)) == Seq((1, 2)))
  }

  test("DJ includes point and upper edge contacts on sparse file partition extents") {
    val grid = new GridPartitioner(new EnvelopeNDLite(2, 0, 0, 12, 4), Array(3, 1))
    val rows = records(feature("POINT (1 1)", 1), feature("POINT (2 2)", 2),
      feature("POINT (6 2)", 3), feature("POINT (10 3)", 4))
    val path = new java.io.File(scratchDir, "points").getPath
    rows.spatialPartition(grid).writeSpatialFile(path, "wkt")
    val points = sparkContext.spatialFile(path, "wkt")
    val actual = SpatialJoin.spatialJoinDJ(points, points, ESJPredicate.Intersects).collect()
    assert(actual.map(p => p._1.getGeometry.toText -> p._2.getGeometry.toText).sorted.toSeq ==
      rows.collect().map(p => p.getGeometry.toText -> p.getGeometry.toText).sorted.toSeq)
  }

  test("DJ joins logical rows from a stored nonreplicating index with overlapping data extents") {
    val grid = new GridPartitioner(new EnvelopeNDLite(2, 0, 0, 10, 4), Array(2, 1))
    grid.setDisjointPartitions(false)
    val rows = Seq(feature("POINT (1 0)", 1), feature("POINT (4 2)", 2),
      feature("POINT (4 2)", 2), feature("POLYGON ((3 0, 3 4, 7 4, 7 0, 3 0))", 3))
    val path = new java.io.File(scratchDir, "overlapping-data-extents").getPath
    records(rows: _*).spatialPartition(grid).writeSpatialFile(path, "wkt")
    val disk = sparkContext.spatialFile(path, "wkt")
    def key(a: IFeature, b: IFeature) = (a.getGeometry.toText, b.getGeometry.toText)
    val expected = for (a <- rows; b <- rows if a.getGeometry.intersects(b.getGeometry)) yield key(a, b)
    assert(disk.count() == rows.length)
    val actual = SpatialJoin.spatialJoinDJ(disk, disk, ESJPredicate.Intersects).collect()
    assert(actual.map { case (a, b) => key(a, b) }.sorted.toSeq == expected.sorted)
    assert(disk.count() == rows.length)
  }

  test("PBSM with finite R-star sample bounds retains matches at and beyond leaf sample extents") {
    val rows = for (x <- 0 to 5; y <- 0 to 5) yield feature(s"POINT ($x $y)", 6*x + y)
    val input = records(rows: _*)
    val expected = for (a <- rows; b <- rows if a.getGeometry.intersects(b.getGeometry))
      yield (a.getInt(1), b.getInt(1))
    val joined = SpatialJoin.spatialJoinPBSM(input, input, ESJPredicate.Intersects, opts = Seq(
      SpatialJoin.PBSMPartitioner -> "rstree-b", "RSBalance.ExpandToInf" -> "false",
      SpatialJoin.PBSMMultiplier -> "2"))
    assert(ids(joined) == expected.sorted)
  }

  for (partitioner <- Seq("kdtree", "str")) {
    test(s"PBSM $partitioner preserves full-domain polygon pairs and split-edge points") {
      val points = for (x <- 0 to 7; y <- 0 to 3) yield feature(s"POINT ($x $y)", 4*x + y)
      val polygon = feature("POLYGON ((0 0, 0 3, 7 3, 7 0, 0 0))", 32)
      val left = points :+ polygon
      val expected = for (a <- left; b <- points if a.getGeometry.intersects(b.getGeometry))
        yield (a.getInt(1), b.getInt(1))
      val joined = SpatialJoin.spatialJoinPBSM(records(left: _*), records(points: _*), ESJPredicate.Intersects,
        opts = Seq(SpatialJoin.PBSMPartitioner -> partitioner, SpatialJoin.PBSMMultiplier -> "2"))
      assert(ids(joined) == expected.sorted)
    }
  }

  test("DJ refines stored and in-memory 3-D boxes without losing matches or counting Z replicas") {
    val grid = new GridPartitioner(new EnvelopeNDLite(3, 0, 0, 0, 10, 10, 10), Array(1, 1, 2))
    def box(id: Int, low: Int, high: Int) = Feature.append(
      Feature.create(null, new EnvelopeND(GeometryReader.DefaultGeometryFactory, 3, 1, 1, low, 4, 4, high)), id, "id")
    val path = new java.io.File(scratchDir, "boxes3d").getPath
    records(box(1, 0, 2), box(2, 4, 7)).spatialPartition(grid).writeSpatialFile(path, "envelopek(3)")
    val disk = sparkContext.spatialFile(path, "envelopek(3)")
    val memory = records(box(3, 1, 6), box(4, 8, 10)).spatialPartition(grid)
    assert(disk.collect().forall(f => f.getGeometry.asInstanceOf[EnvelopeND].getCoordinateDimension == 3))
    val result = SpatialJoin.spatialJoinDJ(disk, memory, ESJPredicate.MBRIntersects).collect()
    assert(result.map { case (a, b) => (a.get(1).toString, b.getInt(1)) }.sorted.toSeq ==
      Seq(("1", 3), ("2", 3)))
    val reversed = SpatialJoin.spatialJoinDJ(memory, disk, ESJPredicate.MBRIntersects).collect()
    assert(reversed.map { case (b, a) => (b.getInt(1), a.get(1).toString) }.sorted.toSeq ==
      Seq((3, "1"), (3, "2")))
  }

  test("closed PBSM grid routes touched cells without materializing partition envelopes") {
    var materialized = 0
    val grid = new GridPartitioner(new EnvelopeNDLite(2, 0, 0, 256, 256), Array(256, 256)) {
      override def getPartitionMBR(id: Int, result: EnvelopeNDLite): Unit = {
        materialized += 1
        super.getPartitionMBR(id, result)
      }
    }
    val route = new SpatialJoinHelper.ClosedGrid(grid)
    // Four closed cells meet at this corner. Their least numbered cell owns it.
    assert(route.candidates(new Envelope(130, 130, 96, 96)).toSet ==
      Set(95*256+129, 95*256+130, 96*256+129, 96*256+130))
    assert(route.owner(130, 96) == 95*256+129)
    assert(route.candidates(new Envelope(256, 256, 256, 256)).toList == List(65535))
    assert(route.candidates(new Envelope(-4, -1, 3, 4)).isEmpty)
    info(s"$materialized partition envelopes materialized for a 65,536-cell PBSM grid")
    assert(materialized == 0)
  }

  test("PBSM returns an empty result for an empty input") {
    val left = records()
    val right = records(feature(square, 2))
    assert(SpatialJoin.spatialJoinPBSM(left, right, ESJPredicate.Intersects).isEmpty())
  }

  test("PBSM handles a line-shaped global intersection") {
    val left = records(feature(square, 1))
    val right = records(feature("POLYGON ((2 0, 2 2, 3 2, 3 0, 2 0))", 2))
    assert(ids(SpatialJoin.spatialJoinPBSM(left, right, ESJPredicate.Intersects)) == Seq((1, 2)))
  }

}
