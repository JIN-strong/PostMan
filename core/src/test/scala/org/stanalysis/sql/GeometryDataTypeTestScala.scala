package org.stanalysis.sql

import org.apache.spark.sql.udt.GeometryDataType
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.expr
import org.apache.spark.sql.types.{DataType, StructType}
import org.junit.rules.TemporaryFolder
import org.locationtech.jts.geom.Geometry
import org.locationtech.jts.io.WKTReader
import org.scalatest.BeforeAndAfter

class GeometryDataTypeTestScala extends TestBaseScala with BeforeAndAfter {
  import sparkSession.implicits._

  var tempFolder: TemporaryFolder = new TemporaryFolder
  var dataFrame: DataFrame = _

  before {
    dataFrame = Seq(Tuple2(47.636, 9.389))
      .toDF("latitude", "longitude")
      .withColumn("point", expr("ST_Point(longitude, latitude)"))
  }

  describe("GeometryDataType Test") {
    it("Should write dataframe with geometry in Parquet format") {
      tempFolder.create()

      dataFrame.write.parquet(tempFolder.getRoot.getPath + "/parquet")

      val readDataFrame = sparkSession.read.parquet(tempFolder.getRoot.getPath + "/parquet")
      val row = readDataFrame.collect()(0)
      assert(row.getAs[Double]("latitude") == 47.636)
      assert(row.getAs[Double]("longitude") == 9.389)
      assert(row.getAs[Geometry]("point").equals(new WKTReader().read("POINT (9.389 47.636)")))
    }

    it("Should be able to render and parse JSON schema") {
      assert(DataType.fromJson(dataFrame.schema.json).asInstanceOf[StructType].equals(dataFrame.schema))
    }

    it("Case object and new instance should be equals") {
      assert(GeometryDataType.equals(new GeometryDataType))
    }
  }

  after {
    tempFolder.delete()
  }
}
