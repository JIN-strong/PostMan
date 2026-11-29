package org.apache.spark.sql.udf.dataFrameAPI

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.{col, udaf}
import org.apache.spark.sql.udf.function.{ST_Envelope_Aggr, ST_Intersection_Aggr, ST_Union_Aggr}

object st_aggregates extends DataFrameAPI {
  def ST_Envelope_Aggr(geometry: Column): Column = {
    val aggrFunc = udaf(new ST_Envelope_Aggr)
    aggrFunc(geometry)
  }

  def ST_Envelope_Aggr(geometry: String): Column = {
    val aggrFunc = udaf(new ST_Envelope_Aggr)
    aggrFunc(col(geometry))
  }

  def ST_Intersection_Aggr(geometry: Column): Column = {
    val aggrFunc = udaf(new ST_Intersection_Aggr)
    aggrFunc(geometry)
  }

  def ST_Intersection_Aggr(geometry: String): Column = {
    val aggrFunc = udaf(new ST_Intersection_Aggr)
    aggrFunc(col(geometry))
  }

  def ST_Union_Aggr(geometry: Column): Column = {
    val aggrFunc = udaf(new ST_Union_Aggr)
    aggrFunc(geometry)
  }

  def ST_Union_Aggr(geometry: String): Column = {
    val aggrFunc = udaf(new ST_Union_Aggr)
    aggrFunc(col(geometry))
  }
}