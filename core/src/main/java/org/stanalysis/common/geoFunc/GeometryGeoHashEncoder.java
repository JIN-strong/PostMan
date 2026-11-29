package org.stanalysis.common.geoFunc;

import org.locationtech.jts.geom.*;

public class GeometryGeoHashEncoder {
  private static GeometryFactory geometryFactory = new GeometryFactory();

  public static String calculate(Geometry geom, int precision) {
    Envelope gbox = geom.getEnvelope().getEnvelopeInternal();
    // Latitude can take values in [-90, 90]
    // Longitude can take values in [-180, 180]
    if (gbox.getMinX() < -180 || gbox.getMinY() < -90 || gbox.getMaxX() > 180 || gbox.getMaxY() > 90) {
        return null;
    }

    double lon = gbox.getMinX() + (gbox.getMaxX() - gbox.getMinX()) / 2;
    double lat = gbox.getMinY() + (gbox.getMaxY() - gbox.getMinY()) / 2;

    return PointGeoHashEncoder.calculateGeoHash(geometryFactory.createPoint(new Coordinate(lon, lat)), precision);
  }
}

class PointGeoHashEncoder {
  private static String base32 = "0123456789bcdefghjkmnpqrstuvwxyz";
  private static int[] bits = new int[] { 16, 8, 4, 2, 1 };

  public static String calculateGeoHash(Point geom, long precision) {
    BBox bbox = new BBox(-180, 180, -90, 90);
    long precisionUpdated = Math.min(precision, 20);
    if (precision <= 0) {
      return "";
    }
    return geoHashAggregate(geom, precisionUpdated, 0, "", true, bbox, 0, 0);

  }

  private static String geoHashAggregate(Point point, long precision, long currentPrecision,
                                         String geoHash, boolean isEven, BBox bbox, int bit, int ch) {
    if (currentPrecision >= precision) {
      return geoHash;
    }

    BBox updatedBbox = null;
    int updatedCh = -1;
    if (isEven) {
      double mid = (bbox.startLon + bbox.endLon) / 2.0;
      if (point.getX() >= mid) {
        updatedBbox = new BBox(bbox);
        updatedBbox.startLon = mid;
        updatedCh = ch | bits[bit];
      } else {
        updatedBbox = new BBox(bbox);
        updatedBbox.endLon = mid;
        updatedCh = ch;
      }
    } else {
      double mid = (bbox.startLat + bbox.endLat) / 2.0;
      if (point.getY() >= mid) {
        updatedBbox = new BBox(bbox);
        updatedBbox.startLat = mid;
        updatedCh = ch | bits[bit];
      } else {
        updatedBbox = new BBox(bbox);
        updatedBbox.endLat = mid;
        updatedCh = ch;
      }
    }
    if (bit < 4) {
      return geoHashAggregate(
              point,
              precision,
              currentPrecision,
              geoHash,
              !isEven,
              updatedBbox,
              bit + 1,
              updatedCh
      );
    } else {
      String geoHashUpdated = geoHash + base32.charAt(updatedCh);
      return geoHashAggregate(
              point,
              precision,
              currentPrecision + 1,
              geoHashUpdated,
              !isEven,
              updatedBbox,
              0,
              0
      );
    }
  }
}
