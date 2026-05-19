package com.learning.kafka;

import com.learning.kafka.partitioner.CustomPartitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Pure unit test — no Spring, no Kafka. Just verifies the routing rule. */
class PartitionerTest {

    @Test
    void vipKeysGoToPartitionZero() {
        Cluster cluster = clusterWith("test", 4);
        CustomPartitioner partitioner = new CustomPartitioner();

        int partition = partitioner.partition("test", "VIP-CUST-1", "VIP-CUST-1".getBytes(),
                null, null, cluster);

        assertThat(partition).isZero();
    }

    @Test
    void nonVipKeysStayOutOfPartitionZero() {
        Cluster cluster = clusterWith("test", 4);
        CustomPartitioner partitioner = new CustomPartitioner();

        for (int i = 0; i < 50; i++) {
            int partition = partitioner.partition("test", "regular-" + i,
                    ("regular-" + i).getBytes(), null, null, cluster);
            assertThat(partition).isBetween(1, 3);
        }
    }

    private static Cluster clusterWith(String topic, int partitions) {
        Node node = new Node(0, "localhost", 9092);
        PartitionInfo[] infos = new PartitionInfo[partitions];
        for (int i = 0; i < partitions; i++) {
            infos[i] = new PartitionInfo(topic, i, node, new Node[]{node}, new Node[]{node});
        }
        return new Cluster("test-cluster", List.of(node), List.of(infos),
                java.util.Collections.emptySet(), java.util.Collections.emptySet());
    }
}
