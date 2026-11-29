package org.apache.spark.sql.udt.index

import org.apache.spark.sql.catalyst.util.{ArrayData, GenericArrayData}
import org.apache.spark.sql.types.{ArrayType, ByteType, DataType, UserDefinedType}
import org.locationtech.jts.index.SpatialIndex

class IndexDataType extends UserDefinedType[SpatialIndex] {
  override def sqlType: DataType = ArrayType(ByteType, containsNull = false)

  override def serialize(obj: SpatialIndex): GenericArrayData = {
    new GenericArrayData(IndexSerializer.serialize(obj))
  }

  override def deserialize(datum: Any): SpatialIndex = {
    datum match {
      case values: ArrayData => {
        IndexSerializer.deserialize(values)
      }
    }
  }

  override def userClass: Class[SpatialIndex] = classOf[SpatialIndex]
}
