
package org.stanalysis.common;

import com.esotericsoftware.kryo.Kryo;
import org.apache.log4j.Logger;
import org.apache.spark.serializer.KryoRegistrator;

public class STKryoRegistrator
        implements KryoRegistrator
{

    final static Logger log = Logger.getLogger(STKryoRegistrator.class);

    @Override
    public void registerClasses(Kryo kryo)
    {
//        TODO Serialization is not stable yet, so these registrations are disabled.
//
//        SpatialIndexSerde indexSerializer = new SpatialIndexSerde();
//
//        log.info("Registering custom serializers for geometry types");
//
//        kryo.register(Quadtree.class, indexSerializer);
//        kryo.register(STRtree.class, indexSerializer);
    }
}
