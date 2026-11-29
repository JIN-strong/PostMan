package org.stanalysis.sql.geoparquet

import org.apache.log4j.{Level, Logger}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.udf.UdfRegistrator
import org.scalatest.{BeforeAndAfterAll, FunSpec}

trait TestBaseScala extends FunSpec with BeforeAndAfterAll {
  Logger.getRootLogger().setLevel(Level.WARN)
  Logger.getLogger("org.apache").setLevel(Level.WARN)
  Logger.getLogger("com").setLevel(Level.WARN)
  Logger.getLogger("akka").setLevel(Level.WARN)
  Logger.getLogger("org.stanalysis").setLevel(Level.WARN)

  val warehouseLocation = System.getProperty("user.dir") + "/target/"
  val sparkSession = SqlTestContext.builder().
    master("local[*]").appName("stAnalysissqlScalaTest")
    .config("spark.sql.warehouse.dir", warehouseLocation)
    // We need to be explicit about broadcasting in tests.
    .getOrCreate()
  protected val resourceFolder: String = classOf[TestBaseScala].getClassLoader.getResource("").getPath

  override def beforeAll(): Unit = {
    SqlTestContext.create(sparkSession)
  }

  override def afterAll(): Unit = {
//    UdfRegistrator.dropAll(sparkSession)
    //spark.stop
  }

  def loadCsv(path: String): DataFrame = {
    sparkSession.read.format("csv").option("delimiter", ",").option("header", "false").load(path)
  }
}
