
package org.stanalysis.common.enums;

import java.io.Serializable;



/**
 * The Enum IndexType.
 */
public enum IndexType
        implements Serializable
{

    /**
     * The quadtree.
     */
    QUADTREE,

    /**
     * The rtree.
     */
    STRTREE;

    /**
     * Gets the index type.
     *
     * @param str the str
     * @return the index type
     */
    public static IndexType getIndexType(String str)
    {
        for (IndexType me : IndexType.values()) {
            if (me.name().equalsIgnoreCase(str)) { return me; }
        }
        return null;
    }
}
