package org.apache.spark.sql.udt.index

import com.esotericsoftware.kryo.Kryo
import com.esotericsoftware.kryo.io.{Input, Output}
import org.apache.spark.sql.catalyst.util.ArrayData
import org.locationtech.jts.index.SpatialIndex

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}

// This is a wrapper of StAnalysis core kryo serializer
object IndexSerializer {
  def serialize(index: SpatialIndex): Array[Byte] = {
    val out = new ByteArrayOutputStream()
    val kryo = new Kryo()
    val output = new Output(out)
    kryo.writeObject(output, index)
    output.close()
    return out.toByteArray
  }

  def deserialize(values: ArrayData): SpatialIndex = {
    val in = new ByteArrayInputStream(values.toByteArray())
    val kryo = new Kryo()
    val input = new Input(in)
    val spatialIndex = kryo.readObject(input, classOf[SpatialIndex])
    input.close()
    return spatialIndex.asInstanceOf[SpatialIndex]
  }

}
