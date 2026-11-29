package org.apache.spark.sql.udf.function.tool

import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.udt.GeometryDataType
import org.locationtech.jts.geom.Geometry

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream}

/**
  * SerDe using the WKB reader and writer objects
  */
object GeometrySerializer {

  /**
   * Given a geometry returns array of bytes
   *
   * @param geometry JTS geometry
   * @return Array of bites represents this geometry
   */
  def serialize(geometry: Geometry): Array[Byte] = {
    val baos = new ByteArrayOutputStream()
    val dataoutput = new DataOutputStream(baos)
    GeometryDataType.geometryWriter.write(geometry, dataoutput, true)
    dataoutput.close()
    baos.toByteArray
  }

  /**
    * Given ArrayData returns Geometry
    *
    * @param value ArrayData
    * @return JTS geometry
    */
  def deserialize(datum: Any): Geometry = {
    val datainput = new DataInputStream(new ByteArrayInputStream(datum.asInstanceOf[Array[Byte]]))
    GeometryDataType.geometryReader.parse(datainput).asInstanceOf[Geometry ]
  }
}
