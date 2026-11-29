
package org.stanalysis.io.formatv1

import org.stanalysis.io.formatv1.csv.CSVReaderLite
import org.apache.spark.st_analysis.utils.ScalaSparkTest
import org.scalatest.FunSuite

import java.io.{File, FileInputStream, PrintStream}


class CSVReaderLiteTest extends FunSuite with ScalaSparkTest {
  test("Read master file") {
    val input = getClass.getResourceAsStream("/io/test.partitions")
    val reader = new CSVReaderLite(input, separator = '\t')
    try {
      val records = reader.toArray
      assertResult(44)(records.length)
      assertResult("0")(records(0).getAs[String]("ID"))
      assertResult("part-00021")(records(1).getAs[String]("File Name"))
    } finally {
      reader.close()
    }
  }

  test("Separator in quoted field") {
    val file = new File(scratchDir, "test.txt")
    try {
      val output = new PrintStream(file)
      output.println("ID,Name")
      output.println("1,'Doe,Jane'")
      output.close()
      val input = new FileInputStream(file)
      val reader = new CSVReaderLite(input, separator = ',')
      try {
        val records = reader.toArray
        assertResult(1)(records.length)
        assertResult("1")(records(0).getAs[String]("ID"))
        assertResult("Doe,Jane")(records(0).getAs[String]("Name"))
      } finally {
        reader.close()
      }
    } finally {
      if (file.exists())
        file.delete()
    }
  }
}
