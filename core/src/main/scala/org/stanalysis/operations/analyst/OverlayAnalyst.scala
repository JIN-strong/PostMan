package org.stanalysis.operations.analyst

import org.stanalysis.common.util.OperationParam
import org.stanalysis.core.spatialType.{Feature, IFeature}
import org.stanalysis.core.utils.SpatialDataTypes.SpatialRDD
import org.locationtech.jts.operation.overlay.OverlayOp

object OverlayAnalyst {
  @OperationParam(
    description = "overlay type",
    required = false,
    defaultValue = "INTERSECTION"
  )
  val Type = "Overlay.type"

  def Overlay(leftRDD: SpatialRDD, rightRDD: SpatialRDD, ttype: String): SpatialRDD = {
    val overlayParams = mapStringToOverlayType(ttype)
    val judgement: LoopOverlayJudgement = new LoopOverlayJudgement(overlayParams)
    leftRDD.zipPartitions(rightRDD)(judgement.call)
  }

  def mapStringToOverlayType(str: String): Int = {
    str.toUpperCase match {
      case "INTERSECTION" => 1
      case "UNION" => 2
      case "DIFFERENCE" => 3
      case "SYMDIFFERENCE" => 4
      case _ => throw new IllegalArgumentException(s"Unsupported Overlay Type: $str")
    }
  }
}

class LoopOverlayJudgement(overlayType: Int) extends Serializable {
  def call(iteratorObject: Iterator[IFeature], iteratorWindow: Iterator[IFeature]): Iterator[IFeature] = {
    if (!iteratorObject.hasNext || !iteratorWindow.hasNext) {
      return Iterator.empty
    }

    var result = Array.empty[IFeature]
    var queryObjects = List.empty[IFeature]

    while (iteratorObject.hasNext) {
      queryObjects = queryObjects :+ iteratorObject.next()
    }

    while (iteratorWindow.hasNext) {
      val window = iteratorWindow.next()
      for (i <- queryObjects.indices) {
        val x = queryObjects(i)
        val overlayOp = new OverlayOp(window.getGeometry, x.getGeometry)
        val res = overlayOp.getResultGeometry(overlayType)
        if (!res.isEmpty) {
          result = result :+ Feature.create(x, res)
        }
      }
    }
    result.iterator
  }


}



