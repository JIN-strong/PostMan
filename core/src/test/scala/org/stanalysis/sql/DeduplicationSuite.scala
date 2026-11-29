
package org.stanalysis.sql

import org.apache.spark.sql.functions.expr

class DeduplicationSuite extends TestBaseScala {
  import sparkSession.implicits._
  describe("StAnalysis-SQL Deduplication") {
    it("Deduplicate of two joins in a single execution stage") {
      val left = Seq("POLYGON ((3 0, 3 3, 0 3, 0 0, 3 0))",
        "POLYGON ((4 1, 4 4, 1 4, 1 1, 4 1))",
        "POLYGON ((3 1, 3 4, 0 4, 0 1, 3 1))",
        "POLYGON ((4 0, 4 3, 1 3, 1 0, 4 0))")
        .toDF("left_geom")
        .withColumn("left_geom", expr("ST_GeomFromText(left_geom)"))
      val right = Seq("POLYGON ((4 0, 4 4, 0 4, 0 0, 4 0))")
        .toDF("right_geom")
        .withColumn("right_geom", expr("ST_GeomFromText(right_geom)"))
      val joined = left.join(right, expr("ST_Intersects(left_geom, right_geom)"))
      val result = joined.unionAll(joined)
      assert(result.count() == 8)
    }
  }
}
