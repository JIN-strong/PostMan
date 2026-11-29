package org.stanalysis

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.optimization.SpatialFilterPushDownForGeoParquet
import org.apache.spark.sql.udf.UdfRegistrator
import org.apache.spark.sql.udt.UdtRegistrator
import org.stanalysis.io.formatv2.shapefilev2.SpatialFilterPushDownForShapefile

object STAnalysis {
  /** Registers spatial SQL types, functions, and optimizer rules for an existing Spark session. */
  def register(spark: SparkSession): Unit = {
    UdtRegistrator.synchronized {
      UdtRegistrator.registerAll()
    }

    spark.synchronized {
      UdfRegistrator.registerAll(spark)

      val experimental = spark.experimental
      if (!experimental.extraOptimizations.contains(SpatialFilterPushDownForShapefile)) {
        experimental.extraOptimizations :+= SpatialFilterPushDownForShapefile
      }
      if (!experimental.extraOptimizations.exists(_.isInstanceOf[SpatialFilterPushDownForGeoParquet])) {
        experimental.extraOptimizations :+= new SpatialFilterPushDownForGeoParquet(spark)
      }
    }
  }
}
