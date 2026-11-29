
package org.stanalysis.io.formatv1.csv;

import org.stanalysis.core.spatialType.EnvelopeND;
import org.stanalysis.core.spatialType.GeometryReader;
import org.stanalysis.core.spatialType.EnvelopeND;
import org.stanalysis.core.spatialType.GeometryReader;

import java.util.function.BiFunction;

/**
 * A function that parses a CSV representation of envelopes represented as (minimum coordinates, maximum coordinates)
 * Each of them is a coordinate of a point as (x, y, z, ...).
 */
public class CSVEnvelopeDecoder implements BiFunction<String, EnvelopeND, EnvelopeND> {

  private CSVEnvelopeDecoder() {}

  public static final CSVEnvelopeDecoder instance = new CSVEnvelopeDecoder();

  @Override
  public EnvelopeND apply(String s, EnvelopeND env) {
    String[] parts = s.split(",");
    assert (parts.length % 2) == 0;
    int numDimensions = parts.length / 2;
    if (env == null)
      env = new EnvelopeND(GeometryReader.DefaultInstance.getGeometryFactory(), numDimensions);
    else
      env.setCoordinateDimension(numDimensions);
    for (int d$ = 0; d$ < numDimensions; d$++) {
      env.setMinCoord(d$, Double.parseDouble(parts[d$]));
      env.setMaxCoord(d$, Double.parseDouble(parts[numDimensions + d$]));
    }
    return env;
  }
}
