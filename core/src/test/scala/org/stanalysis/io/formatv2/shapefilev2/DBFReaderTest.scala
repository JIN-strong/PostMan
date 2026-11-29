
package org.stanalysis.io.formatv2.shapefilev2

import org.stanalysis.io.formatv1.shapefile.DBFConstants
import org.apache.spark.st_analysis.utils.SpatialTest
import org.scalatest.FunSuite

import java.io.DataInputStream
import java.util.GregorianCalendar


class DBFReaderTest extends FunSuite with SpatialTest {
  test("Read header of DBF file") {
    val in = new DataInputStream(getClass.getResourceAsStream("/io/usa-major-cities/usa-major-cities.dbf"))
    val reader = new DBFReader(in)
    try {
      assertResult(4)(reader.header.fieldDescriptors.length)
      assertResult(120)(reader.header.numRecords)
      var recordCount: Int = 0
      for (record <- reader) {
        assertResult(4)(record.length)
        assert(record(3) != null)
        recordCount += 1
      }
      assertResult(120)(recordCount)
    } finally {
      reader.close()
    }
  }

  test("Parse fields") {
    val dbfFiles = Array("/io/usa-major-cities/usa-major-cities.dbf",
      "/io/usa-major-highways/usa-major-highways.dbf",
      "/io/simple-with-dates.dbf")
    for (dbfFile <- dbfFiles) {
      val reader = new DBFReader(new DataInputStream(getClass.getResourceAsStream(dbfFile)))
      try {
        for (record <- reader) {
          for (attribute <- record)
            assert(attribute != null)
        }
      } finally {
        reader.close()
      }
    }
  }

  test("Parse dates") {
    val in = new DataInputStream(getClass.getResourceAsStream("/io/simple-with-dates.dbf"))
    val reader = new DBFReader(in)
    try {
      assert(reader.hasNext, "Expected to find records in the file")
      val record = reader.next()
      val expected = new GregorianCalendar(DBFConstants.UTC)
      expected.clear()
      expected.set(2018, 12 - 1, 26)
      val expectedDate = new java.sql.Date(expected.getTimeInMillis)
      assertResult(expectedDate)(record(1))
    } finally {
      reader.close()
    }
  }

  test("Should not return null on empty strings") {
    val in = new DataInputStream(getClass.getResourceAsStream("/io/file_with_empty_numbers.dbf"))
    val reader = new DBFReader(in)
    try {
      reader.size
      // No assertions needed. Just make sure that no errors are raised
    } finally {
      reader.close()
    }
  }

  test("Should ignore trailing zeros in strings") {
    val in = new DataInputStream(getClass.getResourceAsStream("/io/nullstrings.dbf"))
    val reader = new DBFReader(in)
    try {
      assert(reader.hasNext)
      val record = reader.next()
      assertResult(null)(record(1))
      assert(reader.hasNext)
      val record2 = reader.next()
      assertResult("Hello")(record2(1))
    } finally {
      reader.close()
    }
  }
}
