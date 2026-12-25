package com.jnks.iot.server.transport.tcp.service;

import com.jnks.iot.server.common.data.Device;
import com.jnks.iot.server.common.data.DeviceProfile;
import com.jnks.iot.server.common.data.device.data.DeviceData;
import com.jnks.iot.server.common.data.device.data.TcpDeviceTransportConfiguration;
import com.jnks.iot.server.common.data.device.profile.DeviceProfileData;
import com.jnks.iot.server.common.data.device.profile.TcpDeviceProfileTransportConfiguration;
import com.jnks.iot.server.common.data.device.profile.TcpTransportConnectMode;
import com.jnks.iot.server.common.data.device.profile.TcpWireAuthenticationMode;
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

class TcpSourceBindingServiceTest {

    private static DeviceProfile profile(UUID id, int port) {
        TcpDeviceProfileTransportConfiguration tc = new TcpDeviceProfileTransportConfiguration();
        tc.setTcpTransportConnectMode(TcpTransportConnectMode.SERVER);
        tc.setTcpWireAuthenticationMode(TcpWireAuthenticationMode.NONE);
        tc.setTcpProfileServerBindPort(port);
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
        TcpDeviceTransportConfiguration tc = new TcpDeviceTransportConfiguration();
        tc.setSourceHost(sourceHost);
        DeviceData data = new DeviceData();
        data.setTransportConfiguration(tc);
        d.setDeviceData(data);
        return d;
    }

    @Test
    void sameSourceHostIsResolvedIndependentlyPerTcpServerProfile() {
        UUID profileA = UUID.randomUUID();
        UUID profileB = UUID.randomUUID();
        DeviceProfile pa = profile(profileA, 1026);
        DeviceProfile pb = profile(profileB, 1027);
        TransportDeviceProfileCache cache = mock(TransportDeviceProfileCache.class);
        when(cache.get(new DeviceProfileId(profileA))).thenReturn(pa);
        when(cache.get(new DeviceProfileId(profileB))).thenReturn(pb);
        TcpSourceBindingService service = new TcpSourceBindingService(
                mock(TcpProtoTransportEntityService.class), cache);
        Device deviceA = device(profileA, "192.168.9.177");
        Device deviceB = device(profileB, "192.168.9.177");

        service.onDeviceUpdated(new DeviceUpdatedEvent(deviceA));
        service.onDeviceUpdated(new DeviceUpdatedEvent(deviceB));

        InetSocketAddress remote = new InetSocketAddress("192.168.9.177", 40000);
        assertThat(service.findDeviceIdForRemoteAddress(pa, remote)).contains(deviceA.getId());
        assertThat(service.findDeviceIdForRemoteAddress(pb, remote)).contains(deviceB.getId());
        assertThat(service.findDeviceIdForRemoteAddress(profile(UUID.randomUUID(), 1028), remote)).isEmpty();
    }
}
