package org.stanalysis.sample

import org.stanalysis.common.STKryoRegistrator
import org.stanalysis.STAnalysis
import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.slf4j.{Logger, LoggerFactory}

trait SparkEnvSet {
  val logger: Logger = LoggerFactory.getLogger(getClass)

  def sparkSession(name: String): SparkSession = {
    val session = SparkSession.builder()
      .master("local[*]")
      .appName(name)
      .config(defaultConf)
      .getOrCreate()
    STAnalysis.register(session)
    session
  }

  def sparkSession2(name: String): SparkSession = {
    val session = SparkSession.builder()
      .appName(name)
      .config(defaultConf)
      .getOrCreate()
    STAnalysis.register(session)
    session
  }


  def defaultConf: SparkConf = {
    val conf = new SparkConf()
      .set("spark.driver.userClassPathFirst", "true")
      .set("spark.executor.userClassPathFirst", "true")
    //      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
//      .set("spark.kryo.registrator", classOf[STKryoRegistrator].getName)
    additionalSparkConf(conf)
    conf
  }

  def additionalSparkConf(conf: SparkConf): Unit = {}
}
