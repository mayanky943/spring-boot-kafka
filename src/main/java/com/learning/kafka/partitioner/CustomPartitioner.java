package com.learning.kafka.partitioner;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;

import java.util.Map;

/**
 * Custom partitioner.
 *
 * <p>The default sticky/round-robin partitioner is fine for most cases. We override it to show
 * how routing works: any key starting with "VIP-" lands on partition 0 (a dedicated lane), all
 * others are distributed across the remaining partitions by hash. This is the typical pattern
 * for prioritising specific customers or message classes.
 */
public class CustomPartitioner implements Partitioner {

    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes, Cluster cluster) {
        int partitionCount = cluster.partitionCountForTopic(topic);
        if (partitionCount <= 1) {
            return 0;
        }
        String stringKey = key == null ? "" : key.toString();
        if (stringKey.startsWith("VIP-")) {
            return 0;
        }
        int hash = Math.abs(stringKey.hashCode());
        // partitions 1..n for non-VIPs
        return 1 + (hash % (partitionCount - 1));
    }

    @Override public void close() { }
    @Override public void configure(Map<String, ?> configs) { }
}
