
package org.apache.spark.sql.udt

import org.stanalysis.core.spatialType.{GeometryReader, GeometryWriter}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.types.{BinaryType, DataType, UserDefinedType}
import org.json4s.JsonAST.JValue
import org.json4s.JsonDSL._
import org.locationtech.jts.geom.Geometry

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream}

/**
 * A user-defined data type for geometry. Notice that due to a limitation in Spark API, we have to put this class
 * in a package under org.apache.spark. See [SPARK-7768](https://issues.apache.org/jira/browse/SPARK-7768) for details
 */
class GeometryDataType extends UserDefinedType[Geometry] {
  override def sqlType: DataType = BinaryType

  override def serialize(geometry: Geometry): Array[Byte] = {
    val baos = new ByteArrayOutputStream()
    val dataoutput = new DataOutputStream(baos)
    GeometryDataType.geometryWriter.write(geometry, dataoutput, true)
    dataoutput.close()
    baos.toByteArray
  }

  override def deserialize(datum: Any): Geometry = {
    val datainput = new DataInputStream(new ByteArrayInputStream(datum.asInstanceOf[Array[Byte]]))
    GeometryDataType.geometryReader.parse(datainput).asInstanceOf[Geometry]
  }

  override def jsonValue: JValue = {
    super.jsonValue mapField {
      case ("class", _) => "class" -> this.getClass.getName.stripSuffix("$")
      case other: Any => other
    }
  }

  override def userClass: Class[Geometry] = classOf[Geometry]

  override def typeName: String = "geometry"

  override def toString: String = "GeometryType"

  override def hashCode(): Int = classOf[GeometryDataType].hashCode()

  override def equals(other: Any): Boolean = other.isInstanceOf[GeometryDataType] || other == GeometryDataType
}

case object GeometryDataType extends GeometryDataType {
  @transient @volatile var _geometryWriter: GeometryWriter = _
  @transient @volatile var _geometryReader: GeometryReader = _

  def geometryType: DataType = GeometryDataType

  def getGeometryFromRow(record: InternalRow, i: Int): Geometry =
    getGeometryFromArray(record.get(i, GeometryDataType).asInstanceOf[Array[Byte]])


  def getGeometryFromArray(array: Array[Byte]): Geometry = {
    val datainput = new DataInputStream(new ByteArrayInputStream(array))
    geometryReader.parse(datainput).asInstanceOf[Geometry]
  }

  def geometryReader: GeometryReader = {
    if (_geometryReader == null)
      _geometryReader = GeometryReader.DefaultInstance
    _geometryReader
  }

  def setGeometryInRow(geometry: Geometry): Array[Byte] = {
    val baos = new ByteArrayOutputStream()
    val dataoutput = new DataOutputStream(baos)
    geometryWriter.write(geometry, dataoutput, true)
    dataoutput.close()
    baos.toByteArray
  }

  def geometryWriter: GeometryWriter = {
    if (_geometryWriter == null)
      _geometryWriter = new GeometryWriter
    _geometryWriter
  }
}