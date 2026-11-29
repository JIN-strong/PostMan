/*
 * Copyright 2018 University of California, Riverside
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
package org.stanalysis.raster;

import org.stanalysis.common.util.STOptions;
import org.stanalysis.core.spatialType.Feature;
import org.stanalysis.core.spatialType.GeometryReader;
import org.stanalysis.core.spatialType.IFeature;
import org.stanalysis.raster.core.ITile;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.st_analysis.utils.JavaSparkTest;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import scala.Tuple2;

import java.util.Arrays;
import java.util.List;

public class RaptorJoinJavaTest extends JavaSparkTest {

  public static GeometryFactory factory = GeometryReader.DefaultGeometryFactory;

  public void testRaptorJoinZS() {
    String rasterFile = makeFileCopy("/raptor/glc2000_small.tif").getPath();
    Geometry testPoly = factory.toGeometry(new Envelope(-82.76, -80.25, 31.91, 35.17));
    List<Tuple2<Long, IFeature>> features = Arrays.asList(new Tuple2<Long, IFeature>(1L, Feature.create(null, testPoly)));
    JavaPairRDD<Long, IFeature> vector = javaSparkContext().<Long, IFeature>parallelizePairs(features);
    JavaRDD<ITile<Integer>> rasters = RasterFileRDD.readRaster(javaSparkContext(), rasterFile, new STOptions());

    JavaRDD<RaptorJoinResult<Integer>> values = RaptorJoin.raptorJoinIDFullJ(rasters, vector, new STOptions());

    // Values sorted by (x, y)
    RaptorJoinResult[] finalValues = values.collect().toArray(new RaptorJoinResult[0]);
    Arrays.sort(finalValues, (a, b) -> (a.x() != b.x()? a.x() - b.x() : a.y() - b.y()));
    assertEquals(6, finalValues.length);
    assertEquals(69, finalValues[0].x());
    assertEquals(48, finalValues[0].y());
  }
}