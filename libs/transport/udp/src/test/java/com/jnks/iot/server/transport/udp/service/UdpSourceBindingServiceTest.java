package com.jnks.iot.server.transport.udp.service;

import com.jnks.iot.server.common.data.Device;
import com.jnks.iot.server.common.data.DeviceProfile;
import com.jnks.iot.server.common.data.device.data.DeviceData;
import com.jnks.iot.server.common.data.device.data.UdpDeviceTransportConfiguration;
import com.jnks.iot.server.common.data.device.profile.DeviceProfileData;
import com.jnks.iot.server.common.data.device.profile.UdpDeviceProfileTransportConfiguration;
import com.jnks.iot.server.common.data.device.profile.UdpWireAuthenticationMode;
import com.jnks.iot.server.common.data.id.DeviceId;
import com.jnks.iot.server.common.data.id.DeviceProfileId;
import com.jnks.iot.server.common.transport.DeviceUpdatedEvent;
import com.jnks.iot.server.common.transport.TransportDeviceProfileCache;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class UdpSourceBindingServiceTest {

    private static DeviceProfile profile(UUID id, int port) {
        UdpDeviceProfileTransportConfiguration tc = new UdpDeviceProfileTransportConfiguration();
        tc.setUdpWireAuthenticationMode(UdpWireAuthenticationMode.NONE);
        tc.setUdpProfileServerBindPort(port);
        DeviceProfileData data = new DeviceProfileData();
        data.setTransportConfiguration(tc);
        DeviceProfile p = new DeviceProfile();
        p.setId(new DeviceProfileId(id));
        p.setProfileData(data);
        return p;
    }

    private static Device device(UUID profileId, String sourceHost) {
        Device d = new Device();
        d.setId(new DeviceId(UUID.randomUUID()));
        d.setDeviceProfileId(new DeviceProfileId(profileId));
        UdpDeviceTransportConfiguration tc = new UdpDeviceTransportConfiguration();
        tc.setSourceHost(sourceHost);
        DeviceData data = new DeviceData();
        data.setTransportConfiguration(tc);
        d.setDeviceData(data);
        return d;
    }

    @Test
    void sameSourceHostIsResolvedIndependentlyPerUdpProfile() {
        UUID profileA = UUID.randomUUID();
        UUID profileB = UUID.randomUUID();
        DeviceProfile pa = profile(profileA, 16802);
        DeviceProfile pb = profile(profileB, 1032);
        TransportDeviceProfileCache cache = mock(TransportDeviceProfileCache.class);
        when(cache.get(new DeviceProfileId(profileA))).thenReturn(pa);
        when(cache.get(new DeviceProfileId(profileB))).thenReturn(pb);
        UdpSourceBindingService service = new UdpSourceBindingService(
                mock(UdpProtoTransportEntityService.class), cache);
        Device deviceA = device(profileA, "192.168.9.177");
        Device deviceB = device(profileB, "192.168.9.177");

        service.onDeviceUpdated(new DeviceUpdatedEvent(deviceA));
        service.onDeviceUpdated(new DeviceUpdatedEvent(deviceB));

        InetSocketAddress remote = new InetSocketAddress("192.168.9.177", 40000);
        assertThat(service.findDeviceIdForRemoteAddress(pa, remote)).contains(deviceA.getId());
        assertThat(service.findDeviceIdForRemoteAddress(pb, remote)).contains(deviceB.getId());
        assertThat(service.findDeviceIdForRemoteAddress(profile(UUID.randomUUID(), 1033), remote)).isEmpty();
    }
}
