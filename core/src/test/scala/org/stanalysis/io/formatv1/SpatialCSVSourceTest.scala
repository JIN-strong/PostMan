
package org.stanalysis.io.formatv1

import org.stanalysis.core.spatialType.GeometryType
import org.stanalysis.io.formatv1.json.SpatialCSVSource
import org.stanalysis.core.spatialType.GeometryType
import org.stanalysis.io.formatv1.json.SpatialCSVSource
import org.apache.spark.sql.udt.GeometryDataType
import org.apache.spark.st_analysis.utils.SpatialTest
import org.locationtech.jts.geom.Geometry
import org.scalatest.FunSuite

import scala.collection.JavaConverters._


class SpatialCSVSourceTest extends FunSuite with SpatialTest {
  // Support quotes around fields that might contain the separator
  // Support three-dimensional points and measures

  test("parse CSV points with no header") {
    val input = locateResource("/io/test.points")
    val dataframe = SpatialCSVSource.read(sparkSession, input.getPath, Seq(SpatialCSVSource.GeometryType -> "point",
      SpatialCSVSource.DimensionColumns -> "0,1", "delimiter" -> ",").toMap.asJava)
    val schema = dataframe.schema
    assertResult(1)(schema.size)
    assertResult(GeometryDataType)(schema.head.dataType)
    assertResult(11)(dataframe.count())
  }

  test("parse TSV with WKT geometries and no header") {
    val input = locateResource("/io/test-geometries.csv")
    val dataframe = SpatialCSVSource.read(sparkSession, input.getPath, Seq(SpatialCSVSource.GeometryType -> "wkt",
      SpatialCSVSource.DimensionColumns -> "1", "delimiter" -> "\t").toMap.asJava)
    val schema = dataframe.schema
    assertResult(3)(schema.size)
    assertResult(GeometryDataType)(schema(1).dataType)
    assertResult(2)(dataframe.count())
  }

  test("parse CSV points with header") {
    val input = locateResource("/io/test-header.csv")
    val dataframe = SpatialCSVSource.read(sparkSession, input.getPath, Seq(SpatialCSVSource.GeometryType -> "point",
      "header" -> "true", SpatialCSVSource.DimensionColumns -> "id,value", "delimiter" -> ",").toMap.asJava)
    val schema = dataframe.schema
    assertResult(2)(schema.size)
    assertResult(GeometryDataType)(schema.head.dataType)
    assertResult(2)(dataframe.count())
  }

  test("parse TSV with WKT geometries and header") {
    val input = locateResource("/io/test_wkt.csv")
    val dataframe = SpatialCSVSource.read(sparkSession, input.getPath, Seq(SpatialCSVSource.GeometryType -> "wkt",
      "header" -> "true", SpatialCSVSource.DimensionColumns -> "geom", "delimiter" -> "\t").toMap.asJava)
    val schema = dataframe.schema
    assertResult(3)(schema.size)
    assertResult(GeometryDataType)(schema(1).dataType)
    assertResult("geom")(schema(1).name)
    assertResult(2)(dataframe.count())
  }

  test("parse envelopes as envelopes") {
    val input = locateResource("/io/test.partitions")
    val dataframe = SpatialCSVSource.read(sparkSession, input.getPath, Seq(SpatialCSVSource.GeometryType -> "envelope",
      "header" -> "true", SpatialCSVSource.DimensionColumns -> "xmin,ymin,xmax,ymax", "delimiter" -> "\t").toMap.asJava)
    val schema = dataframe.schema
    assertResult(6)(schema.size)
    assertResult(GeometryDataType)(schema(5).dataType)
    assertResult("envelope")(schema(5).name)
    assertResult(44)(dataframe.count())
    assertResult(GeometryType.EnvelopeName)(dataframe.first().getAs[Geometry](5).getGeometryType)
  }

  test("parse envelopes as geometries") {
    val input = locateResource("/io/test.partitions")
    val dataframe = SpatialCSVSource.read(sparkSession, input.getPath, Seq(SpatialCSVSource.GeometryType -> "envelope",
      "header" -> "true", SpatialCSVSource.DimensionColumns -> "xmin,ymin,xmax,ymax", "delimiter" -> "\t",
      SpatialCSVSource.JTSEnvelope -> "true").toMap.asJava)
    val schema = dataframe.schema
    assertResult(6)(schema.size)
    assertResult(GeometryDataType)(schema(5).dataType)
    assertResult("envelope")(schema(5).name)
    assertResult(44)(dataframe.count())
    assertResult(GeometryType.PolygonName)(dataframe.first().getAs[Geometry](5).getGeometryType)
  }
}
