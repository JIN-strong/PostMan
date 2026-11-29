
package org.stanalysis.io.formatv1

import org.apache.spark.st_analysis.utils.SpatialTest
import org.scalatest.FunSuite



class SpatialParquetSourceTest extends FunSuite with SpatialTest {
  test("Encode and decode spatial parquet") {
    val input = locateResource("/io/allfeatures.geojson")
    val dataframe = sparkSession.read.format("geojson").load(input.getPath)
    val encodedDataFrame = SpatialParquetSource.encodeSpatialParquet(dataframe)
    val decodedDataFrame = SpatialParquetSource.decodeSpatialParquet(encodedDataFrame, "geometry")
    val expectedData = dataframe.collect()
    val actualData = decodedDataFrame.collect()
    assertResult(expectedData)(actualData)
  }

  test("Encode and decode geo parquet") {
    val input = locateResource("/io/allfeatures.geojson")
    val dataframe = sparkSession.read.format("geojson").load(input.getPath)
    val encodedDataFrame = SpatialParquetSource.encodeGeoParquet(dataframe)
    val decodedDataFrame = SpatialParquetSource.decodeGeoParquet(encodedDataFrame, "geometry")
    val expectedData = dataframe.collect()
    val actualData = decodedDataFrame
      .drop("geometry_minx", "geometry_miny", "geometry_maxx", "geometry_maxy").collect()
    assertResult(expectedData)(actualData)
  }
}
