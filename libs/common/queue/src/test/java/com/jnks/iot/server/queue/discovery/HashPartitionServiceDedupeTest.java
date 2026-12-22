package com.jnks.iot.server.queue.discovery;

import com.google.common.hash.Hashing;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.test.util.ReflectionTestUtils;
import com.jnks.iot.server.common.data.DataConstants;
import com.jnks.iot.server.common.data.id.TenantId;
import com.jnks.iot.server.common.msg.queue.ServiceType;
import com.jnks.iot.server.gen.transport.TransportProtos;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
public class HashPartitionServiceDedupeTest {

    @Mock
    private JnksIotServiceInfoProvider serviceInfoProvider;
    @Mock
    private TenantRoutingInfoService tenantRoutingInfoService;
    @Mock
    private ApplicationEventPublisher applicationEventPublisher;
    @Mock
    private QueueRoutingInfoService queueRoutingInfoService;
    @Mock
    private TopicService topicService;

    private HashPartitionService partitionService;
    private QueueKey mainQueueKey;

    private final TransportProtos.ServiceInfo engine1 = TransportProtos.ServiceInfo.newBuilder()
            .setServiceId("jnks-iot-rule-engine1")
            .addServiceTypes(ServiceType.JNKS_IOT_RULE_ENGINE.name())
            .build();
    private final TransportProtos.ServiceInfo engine2Old = TransportProtos.ServiceInfo.newBuilder()
            .setServiceId("jnks-iot-rule-engine2")
            .addServiceTypes(ServiceType.JNKS_IOT_RULE_ENGINE.name())
            .setSystemInfo(TransportProtos.SystemInfoProto.newBuilder().setCpuUsage(10).setMemoryUsage(10).build())
            .build();
    private final TransportProtos.ServiceInfo engine2New = TransportProtos.ServiceInfo.newBuilder()
            .setServiceId("jnks-iot-rule-engine2")
            .addServiceTypes(ServiceType.JNKS_IOT_RULE_ENGINE.name())
            .addTransports("MQTT")
            .setSystemInfo(TransportProtos.SystemInfoProto.newBuilder().setCpuUsage(20).setMemoryUsage(20).build())
            .build();

    @BeforeEach
    public void setUp() {
        lenient().when(serviceInfoProvider.getServiceType()).thenReturn("jnks-iot-rule-engine");
        lenient().when(serviceInfoProvider.isService(ServiceType.JNKS_IOT_RULE_ENGINE)).thenReturn(true);
        lenient().when(topicService.buildTopicName(anyString())).thenAnswer(invocation -> invocation.getArgument(0));

        TransportProtos.GetQueueRoutingInfoResponseMsg mainRoutingInfo = TransportProtos.GetQueueRoutingInfoResponseMsg.newBuilder()
                .setTenantIdMSB(TenantId.SYS_TENANT_ID.getId().getMostSignificantBits())
                .setTenantIdLSB(TenantId.SYS_TENANT_ID.getId().getLeastSignificantBits())
                .setQueueIdMSB(1L)
                .setQueueIdLSB(1L)
                .setQueueName(DataConstants.MAIN_QUEUE_NAME)
                .setQueueTopic("tb_rule_engine.main")
                .setPartitions(10)
                .build();
        QueueRoutingInfo mainRouting = new QueueRoutingInfo(mainRoutingInfo);
        mainQueueKey = new QueueKey(ServiceType.JNKS_IOT_RULE_ENGINE, mainRouting);
        when(queueRoutingInfoService.getAllQueuesRoutingInfo()).thenReturn(List.of(mainRouting));

        partitionService = new HashPartitionService(serviceInfoProvider, tenantRoutingInfoService,
                applicationEventPublisher, queueRoutingInfoService, topicService);
        ReflectionTestUtils.setField(partitionService, "coreTopic", "jnks_iot_core");
        ReflectionTestUtils.setField(partitionService, "corePartitions", 10);
        ReflectionTestUtils.setField(partitionService, "cfEventTopic", "jnks_iot_cf_event");
        ReflectionTestUtils.setField(partitionService, "cfStateTopic", "jnks_iot_cf_state");
        ReflectionTestUtils.setField(partitionService, "vcTopic", "jnks_iot_version_control");
        ReflectionTestUtils.setField(partitionService, "vcPartitions", 10);
        ReflectionTestUtils.setField(partitionService, "edqsPartitions", 12);
        ReflectionTestUtils.setField(partitionService, "hashFunctionName", "murmur3_128");
        partitionService.init();
        ReflectionTestUtils.setField(partitionService, "hashFunction", Hashing.murmur3_128());
    }

    @Test
    public void duplicateServiceIdNodesAreDedupedDuringPartitionAssignment() {
        partitionService.recalculatePartitions(engine1, List.of(engine2Old, engine2New));

        assertEquals(List.of(1, 3, 5, 7, 9), partitionService.getMyPartitions(mainQueueKey));

        partitionService.recalculatePartitions(engine2New, List.of(engine1, engine2Old));

        List<Integer> engine2Partitions = partitionService.getMyPartitions(mainQueueKey);
        assertEquals(List.of(0, 2, 4, 6, 8), engine2Partitions);

        Set<Integer> allOwned = new HashSet<>(partitionService.getMyPartitions(mainQueueKey));
        partitionService.recalculatePartitions(engine1, List.of(engine2Old, engine2New));
        allOwned.addAll(partitionService.getMyPartitions(mainQueueKey));
        assertEquals(10, allOwned.size());
    }

    @Test
    public void dedupeCollapsesOtherDuplicatesAndKeepsCurrentExcluded() {
        List<TransportProtos.ServiceInfo> unique = HashPartitionService.dedupeServicesByServiceId(
                engine1, List.of(engine2Old, engine2New, engine1));

        assertEquals(1, unique.size());
        assertEquals("jnks-iot-rule-engine2", unique.get(0).getServiceId());
        assertEquals(20, unique.get(0).getSystemInfo().getCpuUsage());
    }
}
