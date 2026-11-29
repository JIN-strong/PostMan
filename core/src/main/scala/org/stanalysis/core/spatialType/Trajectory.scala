package org.stanalysis.core.spatialType

import org.apache.spark.sql.Row
import org.apache.spark.sql.udt.GeometryDataType
import org.apache.spark.sql.types.{DataType, StructField, StructType}
import org.locationtech.jts.geom.LineString

class Trajectory(private var _values: Array[Any], private var _schema: StructType) extends Feature(_values, _schema) {}

object Trajectory {
  def create(geometry: LineString, _names: Array[String], _types: Array[DataType], _values: Array[Any]): Trajectory =
    new Trajectory(Feature.makeValuesArray(geometry, _types, _values), Feature.makeSchema(_names, _types, _values))

  def create(row: Row, geometry: LineString): Trajectory =
    if (row == null) {
      new Trajectory(Array(geometry), StructType(Seq(StructField("g", GeometryDataType))))
    } else {
      val rowValues: Array[Any] = Row.unapplySeq(row).get.toArray
      val rowSchema: StructType = if (row.schema != null) row.schema else Feature.inferSchema(rowValues)
      val iGeom: Int = rowSchema.indexWhere(_.dataType == GeometryDataType)
      if (iGeom == -1) {
        val values: Array[Any] = geometry +: rowValues
        val schema: Seq[StructField] = Seq(StructField("g", GeometryDataType)) ++ rowSchema
        new Trajectory(values, StructType(schema))
      } else {
        val values: Array[Any] = Row.unapplySeq(row).get.toArray
        if (geometry != null)
          values(iGeom) = geometry
        new Trajectory(values, rowSchema)
      }
    }
}
