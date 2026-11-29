package org.stanalysis.io

import org.stanalysis.common.util.STOptions
import org.stanalysis.core.spatialType.IFeature
import org.stanalysis.io.formatv1.function.FeatureReader
import org.apache.hadoop.mapreduce.InputSplit

@SpatialReaderMetadata(shortName = "fakescalareader", noSplit = true, filter = "*.xyz")
class FakeScalaReader extends FeatureReader {
  override def initialize(inputSplit: InputSplit, conf: STOptions): Unit = ???

  override def nextKeyValue(): Boolean = ???

  override def getCurrentValue: IFeature = ???

  override def getProgress: Float = ???

  override def close(): Unit = ???
}