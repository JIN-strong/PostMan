package org.stanalysis.sql.geoparquet

import org.stanalysis.common.STKryoRegistrator
import org.apache.spark.serializer.KryoSerializer
import org.apache.spark.sql.optimization.SpatialFilterPushDownForGeoParquet
import org.apache.spark.sql.udf.UdfRegistrator
import org.apache.spark.sql.udt.UdtRegistrator
import org.apache.spark.sql.{SQLContext, SparkSession}
import org.apache.spark.sql.udf.UdfRegistrator

object SqlTestContext {
  def create(sqlContext: SQLContext): SQLContext = {
    create(sqlContext.sparkSession)
    sqlContext
  }

  /**
    * This is the entry point of the entire StAnalysis system
    * @param sparkSession
    * @return
    */
  def create(sparkSession: SparkSession): SparkSession = {
    if (!sparkSession.experimental.extraOptimizations.exists(_.isInstanceOf[SpatialFilterPushDownForGeoParquet])) {
      sparkSession.experimental.extraOptimizations ++= Seq(new SpatialFilterPushDownForGeoParquet(sparkSession))
    }
    UdtRegistrator.registerAll()
    UdfRegistrator.registerAll(sparkSession)
    sparkSession
  }


  /**
    * This method adds the basic StAnalysis configurations to the SparkSession
    * Usually the user does not need to call this method directly
    * This is only needed when the user needs to manually configure StAnalysis
    * @return
    */
  def builder(): SparkSession.Builder = {
    SparkSession.builder().config("spark.serializer", classOf[KryoSerializer].getName).
      config("spark.kryo.registrator", classOf[STKryoRegistrator].getName)
  }
}
