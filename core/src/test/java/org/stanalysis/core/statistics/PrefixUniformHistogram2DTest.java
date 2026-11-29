
package org.stanalysis.core.statistics;

import org.stanalysis.core.spatialType.EnvelopeNDLite;
import junit.framework.TestCase;

public class PrefixUniformHistogram2DTest extends TestCase {
  public void testCreateFromUniformHistogram() {
    // First, create a regular histogram of 4 columns and 3 rows
    EnvelopeNDLite e = new EnvelopeNDLite(2, 1.0, 2.0, 4.0, 6.0);
    UniformHistogram h = new UniformHistogram(e, 4, 3);
    h.addEntry(new int[]{0, 0}, 5);
    h.addEntry(new int[]{1, 0}, 3);
    h.addEntry(new int[]{1, 1}, 4);
    // Now create the prefix sum histogram
    PrefixUniformHistogram2D ph = new PrefixUniformHistogram2D(h);

    assertEquals(e.getMinCoord(0), ph.getMinCoord(0));
    assertEquals(e.getMinCoord(1), ph.getMinCoord(1));
    assertEquals(e.getMaxCoord(0), ph.getMaxCoord(0));
    assertEquals(e.getMaxCoord(1), ph.getMaxCoord(1));

    assertEquals(8, ph.getValue(new int[] {0, 0}, new int[] {2, 1}));
    assertEquals(12, ph.getValue(new int[] {0, 0}, new int[] {2, 2}));
  }

  public void testWithHoles() {
    // First, create a regular histogram of 4 columns and 3 rows
    EnvelopeNDLite e = new EnvelopeNDLite(2, 0.0, 0.0, 4.0, 4.0);
    UniformHistogram h = new UniformHistogram(e, 4, 4);
    h.addEntry(new int[]{0, 0}, 100);
    h.addEntry(new int[]{3, 2}, 100);
    // Now create the prefix sum histogram
    PrefixUniformHistogram2D ph = new PrefixUniformHistogram2D(h);

    assertEquals(100, ph.getValue(new int[] {3, 2}, new int[] {1, 1}));
  }
}