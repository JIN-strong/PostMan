package org.stanalysis.common.util

import org.apache.spark.util.AccumulatorV2

class TimingAccumulator() extends AccumulatorV2[(String, Long), Map[String, Long]] {
  private var timings = Map.empty[String, Long]

  override def isZero: Boolean = timings.isEmpty

  override def copy(): AccumulatorV2[(String, Long), Map[String, Long]] = {
    val newAccumulator = new TimingAccumulator
    newAccumulator.timings = timings
    newAccumulator
  }

  override def reset(): Unit = timings = Map.empty[String, Long]

  override def add(v: (String, Long)): Unit = {
    timings += v
  }

  override def merge(other: AccumulatorV2[(String, Long), Map[String, Long]]): Unit = {
    other.value.foreach { case (key, value) =>
      timings += (key -> (timings.getOrElse(key, 0L) + value))
    }
  }

  override def value: Map[String, Long] = timings
}

