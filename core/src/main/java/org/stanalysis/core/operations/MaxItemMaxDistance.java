package org.stanalysis.core.operations;

import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.index.strtree.ItemBoundable;
import org.locationtech.jts.index.strtree.ItemDistance;
import scala.Tuple2;

public class MaxItemMaxDistance implements ItemDistance {
    /**
     * Computes the distance between two items.
     *
     * @param item1
     * @param item2
     * @return the distance between the items
     * @throws IllegalArgumentException if the metric is not applicable to the arguments
     */
    @Override
    public double distance(ItemBoundable item1, ItemBoundable item2) {
        if (item1 == item2) return 0;

        Object item1Item = item1.getItem();
        Object item2Item = item2.getItem();
        Envelope boundary;
        Point p;
        if (item1Item instanceof Point) {
            p = (Point) item1Item;
            boundary = ((Tuple2<Integer, Envelope>) item2Item)._2;
        } else if (item2Item instanceof Point) {
            p = (Point) item2Item;
            boundary = ((Tuple2<Integer, Envelope>) item1Item)._2;
        } else {
            throw new IllegalArgumentException("Invalid types of items. One item must be a Point and the other must be an Envelope.");
        }
        double ans;
        ans = Math.max(Math.pow((p.getX() - boundary.getMinX()), 2), Math.pow((p.getX() - boundary.getMaxX()), 2)) +
                Math.max(Math.pow((p.getY() - boundary.getMinY()), 2), Math.pow((p.getY() - boundary.getMaxY()), 2));
        return Math.sqrt(ans);
    }
}
