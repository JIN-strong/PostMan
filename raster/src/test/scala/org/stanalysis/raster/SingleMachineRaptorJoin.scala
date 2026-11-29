/*
 * Copyright 2021 University of California, Riverside
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.stanalysis.raster

import org.stanalysis.common.util.STOptions
import org.stanalysis.core.spatialType.{GeometryHelper, IFeature}
import org.stanalysis.io.formatv1.function.SpatialFileRDD
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.SparkConf

/**
 * A single-machine implementation of Raptor join. This function runs as follows:
 *  - Read the entire vector data and keep it in memory
 *  - Create the JIT-index based on the metadata of the raster files
 *  - Process the JIT-index with the raster file to produce pixels
 * This method is used mainly for to compare the Raptor join approach to optimized single-machine implementations.
 */
object SingleMachineRaptorJoin {
  def main(args: Array[String]): Unit = {
    val conf = new Configuration()
    val t0: Long = System.nanoTime()
    val vectorFileName: String = "./raster/src/test/resources/vectors/ne_110m_admin_0_countries.zip"
    val rasterFileNames: Array[String] = Array("./raster/src/test/resources/rasters/glc2000_small.tif")
    val inputVector: Array[IFeature] = SpatialFileRDD.readLocal(vectorFileName, "shapefile",
      new STOptions(), conf).toArray
    val t1: Long = System.nanoTime()
    val intersections: Array[Intersections] = rasterFileNames.map(rasterFileName => {
      val rasterFS: FileSystem = new Path(rasterFileName).getFileSystem(conf)
      val rasterReader = RasterHelper.createRasterReader(rasterFS, new Path(rasterFileName), new STOptions())
      val intersections = new Intersections()
      intersections.compute(inputVector.map(_.getGeometry), rasterReader.metadata)
      intersections
    })
    val t2: Long = System.nanoTime()
    val intersectionIterator: Iterator[(Long, PixelRange)] = new IntersectionsIterator(rasterFileNames.indices.toArray, intersections)
    val pixelIterator: Iterator[RaptorJoinResult[Float]] = new PixelIterator[Float](intersectionIterator, rasterFileNames, "0")
    val size = pixelIterator.length
    val t3: Long = System.nanoTime()
    println(s"Result size is ${size}. Vector reading time ${(t1-t0)*1E-9}. JIT index built in ${(t2-t1)*1E-9} second. Total time ${(t3-t0)*1E-9} seconds")
  }
}
