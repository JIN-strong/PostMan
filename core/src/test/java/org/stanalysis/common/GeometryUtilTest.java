
package org.stanalysis.common;

import org.stanalysis.common.geoFunc.GeomUtils;
import org.junit.Test;
import org.locationtech.jts.geom.*;

import java.util.List;
import java.util.Objects;

public class GeometryUtilTest {
    public static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

    private Coordinate[] coordArray(double... coordValues) {
        Coordinate[] coords = new Coordinate[(int)(coordValues.length / 2)];
        for (int i = 0; i < coordValues.length; i += 2) {
            coords[(int)(i / 2)] = new Coordinate(coordValues[i], coordValues[i+1]);
        }
        return coords;
    }

    @Test
    public void extractGeometryCollection() {
        MultiPolygon multiPolygon = GEOMETRY_FACTORY.createMultiPolygon(
                new Polygon[] {
                        GEOMETRY_FACTORY.createPolygon(coordArray(0, 1,3, 0,4, 3,0, 4,0, 1)),
                        GEOMETRY_FACTORY.createPolygon(coordArray(3, 4,6, 3,5, 5,3, 4))
                }
        );
        Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(5.0, 8.0));
        GeometryCollection gc1 = GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {
                multiPolygon, point
        });
        GeometryCollection gc = GEOMETRY_FACTORY.createGeometryCollection(
                new Geometry[] {
                        multiPolygon.copy(),
                        gc1
                }
        );
        List<Geometry> geoms = GeomUtils.extractGeometryCollection(gc);
        assert (
                Objects.equals(
                        GeomUtils.getWKT(
                                GEOMETRY_FACTORY.createGeometryCollection(
                                        geoms.toArray(new Geometry[geoms.size()]))),
                        "GEOMETRYCOLLECTION (POLYGON ((0 1, 3 0, 4 3, 0 4, 0 1)), POLYGON ((3 4, 6 3, 5 5, 3 4)), POINT (5 8), POLYGON ((0 1, 3 0, 4 3, 0 4, 0 1)), POLYGON ((3 4, 6 3, 5 5, 3 4)))"
                )
        );
    }


}
