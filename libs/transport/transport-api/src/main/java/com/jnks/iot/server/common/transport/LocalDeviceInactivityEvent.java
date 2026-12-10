package com.jnks.iot.server.common.transport;

import lombok.Getter;
import com.jnks.iot.server.common.data.id.DeviceId;
import com.jnks.iot.server.common.data.id.TenantId;
import com.jnks.iot.server.queue.discovery.event.JnksIotApplicationEvent;

/**
 * Same-JVM inactivity signal so monolith Core can persist {@code active=false}
 * before in-memory queues disappear on restart.
 */
public final class LocalDeviceInactivityEvent extends JnksIotApplicationEvent {

    private static final long serialVersionUID = 1L;

    @Getter
    private final TenantId tenantId;
    @Getter
    private final DeviceId deviceId;
    /** 会话断开时刻；0 表示未知，由 Core 按当前时间处理。 */
    @Getter
    private final long lastInactivityTime;

    public LocalDeviceInactivityEvent(TenantId tenantId, DeviceId deviceId) {
        this(tenantId, deviceId, 0L);
    }

    public LocalDeviceInactivityEvent(TenantId tenantId, DeviceId deviceId, long lastInactivityTime) {
        super(deviceId);
        this.tenantId = tenantId;
        this.deviceId = deviceId;
        this.lastInactivityTime = lastInactivityTime;
    }
}
