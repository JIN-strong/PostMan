package org.stanalysis.operations.analyst

import org.stanalysis.common.util.OperationParam
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.stanalysis.io.formatv1.function.SpatialReader.dataFrameToSpatialRDD
import org.apache.log4j.{LogManager, Logger}
import org.apache.spark.sql.functions.expr
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.locationtech.jts.geom.Geometry

object ZonalAnalyst {
  @OperationParam(
    description = "ZonalAnalyst statisticalType. Support built-in functions in Spark SQL with a single col input parameter ",
    required = false,
    defaultValue = "SUM,AVG,MAX,MIN,COUNT,MEAN"
  )
  val statisticalType = "ZonalAnalyst.statisticalType"
  private val log: Logger = LogManager.getLogger(getClass)

  /**
   * ZonalAnalyst
   *
   * @param spatialRDD input dataset
   * @param zones statistical zones
   * @param needAttributes attributes to aggregate
   * @param statisticalType statistic name
   * @return zonal statistics
   */
  def zonalAnalyst(spatialRDD: SpatialRDD, zones: Array[Geometry], needAttributes: Array[String], statisticalType: Array[String]): SpatialRDD = {
    val arrayOfDataFrames: Array[DataFrame] = zones.map { zone =>
      val insert = spatialRDD.rangeQuery(zone).toDataFrame(SparkSession.getActiveSession.get)
      calculateAggregations(insert, needAttributes, statisticalType)
        .withColumn("Zone", expr(s"ST_GeomFromWKT('${zone.toText}')"))
    }
    val mergedDataFrame = arrayOfDataFrames.reduce(_.union(_))
    val tmp = mergedDataFrame
      .selectExpr(mergedDataFrame.columns.distinct: _*)
    val result = tmp
      .select(tmp.columns.last, tmp.columns.filterNot(_ == tmp.columns.last): _*)
    dataFrameToSpatialRDD(result)
  }


  private def calculateAggregations(df: DataFrame, columns: Array[String], aggregationTypes: Array[String]): DataFrame = {
    val columnExpressions = columns.flatMap { col =>
      aggregationTypes.map { aggType =>
        s"${aggType.toUpperCase()}($col) as ${aggType.toLowerCase()}_$col"
      }
    }

    df.selectExpr(columnExpressions: _*)
  }

}


