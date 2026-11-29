package org.stanalysis.operations.analyst

import org.stanalysis.common.util.OperationParam
import org.stanalysis.core.spatialType.Feature
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.apache.log4j.LogManager
import org.locationtech.jts.geom.LineString
import org.locationtech.jts.operation.buffer.{BufferOp, BufferParameters}

object BufferAnalyst extends Serializable {
  val Log = LogManager.getLogger(getClass)
  @OperationParam(
    description = "The type of BufferAnalyst",
    required = false,
    defaultValue = "Buffer"
  )
  val bufferAnalystType = "BufferAnalyst.type"

  @OperationParam(
    description = "The distances of BufferAnalyst",
    required = false,
    defaultValue = "Array{1.0}"
  )
  val distance = "BufferAnalyst.distance"

  @OperationParam(
    description = "The number of facets into which to divide a fillet of 90 degrees. A value of 8 gives less than 2% max error in the buffer distance. For a max error of < 1%, use QS = 12. For a max error of < 0.1%, use QS = 18.",
    required = false,
    defaultValue = "8"
  )
  val quadrantSegments = "BufferAnalyst.quadrantSegments"

  @OperationParam(
    description = "Specifies a line buffer end cap style",
    required = false,
    defaultValue = "CAP_ROUND"
  )
  val endCapStyle = "BufferAnalyst.endCapStyle"


  def createBuffer(geometryRDD: SpatialRDD, bufferParams: BufferParams, distance: Double): SpatialRDD = {
    geometryRDD.mapPartitions(iter => {
      val bufferedGeometries = iter.map { feature =>
        val bufferedGeometry = BufferOp.bufferOp(feature.getGeometry, distance, new BufferParameters(bufferParams.QuadrantSegments, bufferParams.EndCapStyle))
        Feature.create(feature, bufferedGeometry)
      }
      bufferedGeometries
    })
  }

  def createMultiBuffer(geometryRDD: SpatialRDD, bufferParams: BufferParams, bufferDistances: Array[Double]): SpatialRDD = {
    geometryRDD.mapPartitions(iter => {
      val bufferedGeometries = iter.flatMap { feature =>
        bufferDistances.map { distance =>
          val bufferedGeometry = BufferOp.bufferOp(feature.getGeometry, distance, new BufferParameters(bufferParams.QuadrantSegments, bufferParams.EndCapStyle))
          Feature.create(feature, bufferedGeometry)
        }
      }
      bufferedGeometries
    })
  }

  def createLineOneSideBuffer(lineStringRDD: SpatialRDD, bufferParams: BufferParams, distance: Double): SpatialRDD = {
    lineStringRDD.mapPartitions(iter => {
      if (bufferParams.EndCapStyle != 2) {
        Log.warn("LineOneSideBuffer only supports CAP_FLAT, and is forced to the equivalent of CAP_FLAT.")
      }
      val bufferedGeometries = iter.map { feature => {
        if (feature.getGeometry.isInstanceOf[LineString]) {
          val bufferParametersnew = new BufferParameters(bufferParams.QuadrantSegments)
          bufferParametersnew.setSingleSided(true)
          val bufferedGeometry = BufferOp.bufferOp(feature.getGeometry, distance, bufferParametersnew)
          Feature.create(feature, bufferedGeometry)
        }
        else {
          Log.warn("LineOneSideBuffer only supports LineString. Other geometry types are ignored.")
          null
        }
      }
      }
      bufferedGeometries
    })
  }

  def mapStringToEndCapStyle(str: String): Int = {
    str.toUpperCase match {
      case "CAP_ROUND" => 1
      case "CAP_FLAT" => 2
      case "CAP_SQUARE" => 3
      case _ => throw new IllegalArgumentException(s"Unsupported end cap style: $str")
    }
  }
}


case class BufferParams(QuadrantSegments: Int, EndCapStyle: Int)
