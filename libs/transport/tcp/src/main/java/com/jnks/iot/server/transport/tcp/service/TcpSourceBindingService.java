package com.jnks.iot.server.transport.tcp.service;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import com.jnks.iot.server.common.data.Device;
import com.jnks.iot.server.common.data.DeviceProfile;
import com.jnks.iot.server.common.data.DeviceTransportType;
import com.jnks.iot.server.common.data.StringUtils;
import com.jnks.iot.server.common.data.device.data.DeviceTransportConfiguration;
import com.jnks.iot.server.common.data.device.data.TcpDeviceTransportConfiguration;
import com.jnks.iot.server.common.data.device.profile.TcpDeviceProfileTransportConfiguration;
import com.jnks.iot.server.common.data.device.profile.TcpTransportConnectMode;
import com.jnks.iot.server.common.data.device.profile.TcpWireAuthenticationMode;
import com.jnks.iot.server.common.data.id.DeviceId;
import com.jnks.iot.server.common.transport.DeviceDeletedEvent;
import com.jnks.iot.server.common.transport.DeviceUpdatedEvent;
import com.jnks.iot.server.common.transport.TransportDeviceProfileCache;
import com.jnks.iot.server.gen.transport.TransportProtos;
import com.jnks.iot.common.util.AfterStartUp;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.UnknownHostException;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
/**
 * SERVER + 无线上鉴权时的源 IP → 设备映射（仍使用 Core 访问令牌在传输层静默注册会话）。
 * <p>
 * 每个 TCP SERVER 档案有独立监听端口，映射按 (profileId, 源 IP) 隔离，不同档案可共用同一个 sourceHost。
 */
@ConditionalOnExpression("'${transport.api_enabled:true}'=='true' && '${transport.tcp.enabled:true}'=='true'")
@Service
@RequiredArgsConstructor
@Slf4j
public class TcpSourceBindingService {
    private final TcpProtoTransportEntityService protoEntityService;
    private final TransportDeviceProfileCache deviceProfileCache;
    private final ConcurrentHashMap<String, DeviceId> bindingKeyToDeviceId = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<DeviceId, String> deviceIdToBindingKey = new ConcurrentHashMap<>();
    @AfterStartUp(order = AfterStartUp.REGULAR_SERVICE)
    public void loadAll() {
        log.info("Loading TCP source-host bindings for NONE wire auth");
        int page = 0;
        int pageSize = 512;
        boolean hasNext;
        do {
            TransportProtos.GetTcpDevicesResponseMsg response = protoEntityService.getTcpDevicesIds(page, pageSize);
            for (String id : response.getIdsList()) {
                DeviceId deviceId = new DeviceId(UUID.fromString(id));
                Device device = protoEntityService.getDeviceById(deviceId);
                if (device != null) {
                    upsert(device);
                }
            }
            hasNext = response.getHasNextPage();
            page++;
        } while (hasNext);
        log.info("TCP source bindings loaded: {} entries", bindingKeyToDeviceId.size());
    }
    @EventListener(DeviceUpdatedEvent.class)
    public void onDeviceUpdated(DeviceUpdatedEvent event) {
        Device device = event.getDevice();
        remove(device.getId());
        upsert(device);
    }
    @EventListener(DeviceDeletedEvent.class)
    public void onDeviceDeleted(DeviceDeletedEvent event) {
        remove(event.getDeviceId());
    }
    public Optional<DeviceId> findDeviceIdForRemoteAddress(DeviceProfile profile, SocketAddress remote) {
        if (profile == null || profile.getId() == null || !(remote instanceof InetSocketAddress)) {
            return Optional.empty();
        }
        InetSocketAddress isa = (InetSocketAddress) remote;
        String key = bindingKey(profile.getId().getId(), isa.getAddress().getHostAddress());
        return Optional.ofNullable(bindingKeyToDeviceId.get(key));
    }

    private static String bindingKey(UUID profileId, String normalizedHost) {
        return profileId + "|" + normalizedHost;
    }

    private void remove(DeviceId deviceId) {
        String key = deviceIdToBindingKey.remove(deviceId);
        if (key != null) {
            bindingKeyToDeviceId.remove(key, deviceId);
        }
    }
    private void upsert(Device device) {
        if (device == null || device.getDeviceData() == null || device.getDeviceData().getTransportConfiguration() == null) {
            return;
        }
        DeviceTransportConfiguration tc = device.getDeviceData().getTransportConfiguration();
        if (tc.getType() != DeviceTransportType.TCP || !(tc instanceof TcpDeviceTransportConfiguration)) {
            return;
        }
        TcpDeviceTransportConfiguration dt = (TcpDeviceTransportConfiguration) tc;
        if (StringUtils.isBlank(dt.getSourceHost())) {
            return;
        }
        DeviceProfile profile = deviceProfileCache.get(device.getDeviceProfileId());
        if (profile == null || profile.getProfileData() == null || profile.getProfileData().getTransportConfiguration() == null) {
            return;
        }
        if (!(profile.getProfileData().getTransportConfiguration() instanceof TcpDeviceProfileTransportConfiguration)) {
            return;
        }
        TcpDeviceProfileTransportConfiguration ptc = (TcpDeviceProfileTransportConfiguration) profile.getProfileData().getTransportConfiguration();
        if (ptc.getTcpTransportConnectMode() != TcpTransportConnectMode.SERVER
                || ptc.getTcpWireAuthenticationMode() != TcpWireAuthenticationMode.NONE) {
            return;
        }
        String normalized;
        try {
            normalized = InetAddress.getByName(dt.getSourceHost().trim()).getHostAddress();
        } catch (UnknownHostException e) {
            log.warn("[{}] Invalid sourceHost {}", device.getId(), dt.getSourceHost());
            return;
        }
        UUID profileUuid = profile.getId() != null ? profile.getId().getId()
                : (device.getDeviceProfileId() != null ? device.getDeviceProfileId().getId() : null);
        if (profileUuid == null) {
            return;
        }
        String key = bindingKey(profileUuid, normalized);
        DeviceId existing = bindingKeyToDeviceId.put(key, device.getId());
        if (existing != null && !existing.equals(device.getId())) {
            log.warn("Duplicate TCP sourceHost {} in profile {} for devices {} and {} — last wins",
                    normalized, profileUuid, existing, device.getId());
        }
        deviceIdToBindingKey.put(device.getId(), key);
    }
}