
package org.stanalysis.core.statistics;

import org.stanalysis.core.spatialType.EnvelopeNDLite;
import junit.framework.TestCase;

public class PrefixEulerHistogram2DTest extends TestCase {

  public void testCreateAndSum() {
    EnvelopeNDLite e = new EnvelopeNDLite(2, 0.0, 0.0, 4.0, 4.0);
    EulerHistogram2D h = new EulerHistogram2D(e, 4, 4);
    h.addEntry(0, 0, 2, 2, 3);
    h.addEntry(2, 0, 2, 2, 5);
    h.addEntry(0, 1, 3, 1, 7);
    PrefixEulerHistogram2D ph = new PrefixEulerHistogram2D(h);
    assertEquals(15, ph.getValue(0, 0, 4, 4));
    assertEquals(15, ph.getValue(1, 1, 2, 1));
    assertEquals(8, ph.getValue(1, 0, 2, 1));
  }
}