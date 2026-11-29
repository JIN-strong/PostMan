package org.stanalysis.sql

class AnalysisSQLTest extends TestBaseScala {
  // Composite spatio-temporal analysis examples. See the operator suites for direct primitives.
  describe("StAnalysis-SQL Constructor Test") {
    it("ZoneAnalyst") {
      var pointCsvDF = sparkSession.read.format("csv").option("delimiter", ",").option("header", "true").load(resourceFolder + "analyst/arealm-repeat.csv")
      pointCsvDF.createOrReplaceTempView("pointtable")
      val query =
        s"""
   SELECT
     AVG(attr1) AS avg_attr1,
     SUM(attr1) AS sum_attr1
   FROM
     (
       SELECT
         time,
         attr1,
         ST_Point(pointtable.lat, pointtable.lot) as point
       FROM
         pointtable
       WHERE
         ST_Intersects(ST_Point(pointtable.lat, pointtable.lot), ST_PolygonFromEnvelope(-88.221102, 32.950671, -87.49702, 32.35078))
     ) AS pointDf
 """
      sparkSession.sql(query).show()
    }

    it("ODAnalyst") {
      var pointCsvDF = sparkSession.read.format("csv").option("delimiter", "|").option("header", "false").load(resourceFolder + "analyst/sampleLines.csv")
      pointCsvDF.createOrReplaceTempView("linestringtable")
      val query =
        s"""
  SELECT
    AVG(_c1) AS avg_attr1,
    SUM(_c1) AS sum_attr1
  FROM
    (
      SELECT
        ST_GeomFromWKT(linestringtable._c0) as linestring,
        linestringtable._c1
      FROM
        linestringtable
      WHERE
        ST_Intersects(ST_LineStartPoint(ST_GeomFromWKT(linestringtable._c0)), ST_PolygonFromEnvelope(113.506968, 44.98186, -111.506968, 46.98186))
        AND ST_Intersects(ST_LineEndPoint(ST_GeomFromWKT(linestringtable._c0)), ST_PolygonFromEnvelope(113.506968, 44.98186, -111.506968, 46.98186))
    ) AS linestringDf
"""
      sparkSession.sql(query).show()
    }


    it("TopologyValidator") {
      val boundaries = sparkSession.read.format("csv").option("delimiter", "|").option("header", "false").load(resourceFolder + "analyst/sampleLines.csv")
      boundaries.createOrReplaceTempView("boundaries")
      val query =
        s"""
  WITH lanesDf AS (
    SELECT
      ST_GeomFromWKT(boundaries.geometry) as lanes, *
    FROM
      boundaries
    WHERE ST_GeometryType(ST_GeomFromWKT(boundaries.geometry)) = 'ST_LineString'
  )
  SELECT *
  FROM lanesDf
  WHERE ST_INTERSECTS(lanes, lanes)
  """
      sparkSession.sql(query).show()
    }

    it("KernelDensityAnalyst") {
      var pointCsvDF = sparkSession.read.format("csv").option("delimiter", ",").option("header", "true").load(resourceFolder + "analyst/arealm-repeat.csv")
      pointCsvDF.createOrReplaceTempView("pointtable")
      var pointDf = sparkSession.sql("select ST_Point(lat,lot) as point from pointtable")
      pointDf.createOrReplaceTempView("pointDf")

//      Kernel density SQL requires an explicit analysis region.
      val polygontable = sparkSession.read.format("csv").option("delimiter", "\t").option("header","false").load(resourceFolder + "analyst/zone.csv")
      polygontable.createOrReplaceTempView("polygontable")
      var polygondf = sparkSession.sql("select ST_GeomFromWKT(polygontable._c0) as polygon from polygontable")
      polygondf.createOrReplaceTempView("polygondf")
      polygondf.show()

      // Execute the SQL query.
      val query =
        """
          |WITH Polygons AS (
          |  SELECT
          |    polygon,
          |    ST_MinimumBoundingRadius(polygon) AS boundingRadius
          |  FROM
          |    polygondf
          |),
          |IntersectedPoints AS (
          |  SELECT
          |    Polygons.polygon,
          |    Polygons.boundingRadius.center,
          |    pointdf.point,
          |    ST_Distance(Polygons.boundingRadius.center, pointdf.point) AS distance
          |  FROM
          |    Polygons
          |  JOIN
          |    pointdf
          |  ON
          |    ST_Intersects(Polygons.polygon, pointdf.point)
          |),
          |KernelDensity AS (
          | SELECT
          |   IntersectedPoints.polygon,
          |   IntersectedPoints.center,
          |   ST_KernelDensity(distance, Polygons.boundingRadius.radius) AS kernelDensity
          | FROM
          |   IntersectedPoints
          | JOIN
          |   Polygons
          | ON
          |   IntersectedPoints.polygon = Polygons.polygon
          |  )
          | SELECT
          | polygon,
          | SUM(kernelDensity) AS totalKernelDensity
          | FROM
          | KernelDensity
          | GROUP BY
          | polygon
  """.stripMargin


      // Execute and print the query result.
      sparkSession.sql(query).show()

    }
  }
}
