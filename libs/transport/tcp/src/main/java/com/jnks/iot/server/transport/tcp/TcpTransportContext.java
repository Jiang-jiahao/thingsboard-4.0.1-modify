package com.jnks.iot.server.transport.tcp;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.socket.SocketChannel;
import com.jnks.iot.server.transport.tcp.netty.TcpNettyTransport;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import com.jnks.iot.server.transport.tcp.netty.TcpPipelineBuilder;
import com.jnks.iot.server.transport.tcp.netty.TcpProxyProtocolHandler;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Lazy;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import com.jnks.iot.server.common.scheduler.SchedulerComponent;
import com.jnks.iot.server.common.data.Device;
import com.jnks.iot.server.common.data.DeviceProfile;
import com.jnks.iot.server.common.data.DeviceTransportType;
import com.jnks.iot.server.common.data.StringUtils;
import com.jnks.iot.server.transport.tcp.service.TcpDeferredAuthCatalog;
import com.jnks.iot.server.transport.tcp.service.TcpListenPortRegistry;
import com.jnks.iot.server.transport.tcp.service.TcpProtocolDeviceIdRegistry;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.UnknownHostException;
import com.jnks.iot.server.common.data.device.data.DeviceTransportConfiguration;
import com.jnks.iot.server.common.data.device.data.TcpDeviceTransportConfiguration;
import com.jnks.iot.server.common.data.device.profile.TcpDeviceProfileTransportConfiguration;
import com.jnks.iot.server.common.data.device.profile.TcpWireAuthenticationMode;
import com.jnks.iot.server.transport.tcp.service.TcpProtoTransportEntityService;
import com.jnks.iot.server.transport.tcp.service.TcpSourceBindingService;
import com.jnks.iot.server.common.data.device.profile.TcpTransportConnectMode;
import com.jnks.iot.server.common.data.device.profile.TcpTransportFramingMode;
import com.jnks.iot.server.common.data.id.DeviceId;
import com.jnks.iot.server.common.data.id.DeviceProfileId;
import com.jnks.iot.server.common.data.plugin.ComponentLifecycleEvent;
import com.jnks.iot.server.common.data.security.DeviceCredentials;
import com.jnks.iot.server.common.data.security.DeviceCredentialsType;
import com.jnks.iot.server.common.transport.DeviceProfileUpdatedEvent;
import com.jnks.iot.server.common.transport.DeviceUpdatedEvent;
import com.jnks.iot.server.common.transport.TransportDeviceProfileCache;
import com.jnks.iot.server.common.transport.TransportService;
import com.jnks.iot.server.common.transport.TransportServiceCallback;
import com.jnks.iot.server.common.transport.auth.SessionInfoCreator;
import com.jnks.iot.server.common.transport.auth.ValidateDeviceCredentialsResponse;
import com.jnks.iot.server.common.transport.service.DefaultTransportService;
import com.jnks.iot.server.gen.transport.TransportProtos;
import com.jnks.iot.common.util.AfterStartUp;
import com.jnks.iot.server.transport.tcp.event.TcpTransportListChangedEvent;
import com.jnks.iot.server.transport.tcp.session.TcpDeviceSession;
import com.jnks.iot.server.transport.tcp.util.TcpPayloadUtil;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
@ConditionalOnExpression("'${transport.api_enabled:true}'=='true' && '${transport.tcp.enabled:true}'=='true'")
@Component
@Slf4j
public class TcpTransportContext extends com.jnks.iot.server.common.transport.TransportContext {
    private final TransportDeviceProfileCache deviceProfileCache;
    private final TransportService transportService;
    private final TcpProtoTransportEntityService protoEntityService;
    private final TcpTransportBalancingService balancingService;
    private final TcpSourceBindingService tcpSourceBindingService;
    private final TcpProtocolDeviceIdRegistry tcpProtocolDeviceIdRegistry;
    private final TcpDeferredAuthCatalog tcpDeferredAuthCatalog;
    @Getter
    private final TcpMessageProcessor tcpMessageProcessor;

    private final TcpTransportService tcpTransportService;

    private final Map<DeviceId, TcpDeviceSession> clientSessions = new ConcurrentHashMap<>();
    private final Map<DeviceId, TcpDeviceSession> serverSessions = new ConcurrentHashMap<>();
    private final Collection<DeviceId> allTcpDeviceIds = new ConcurrentLinkedDeque<>();
    private final Map<DeviceId, AtomicInteger> clientReconnectFailureCount = new ConcurrentHashMap<>();
    private final Map<DeviceId, ScheduledFuture<?>> clientReconnectTasks = new ConcurrentHashMap<>();

    /**
     * 正在建连（校验凭证 → 拨号 → 等 TCP 激活）的设备及其开始时间。
     * <p>
     * 建连成功前会话还没进 {@link #clientSessions}，重连任务也已被取消 —— 若不标记"在途"，
     * 兜底扫描会把正在拨号的设备再拨一次，最终可能同时存在两条出站连接。
     */
    private final Map<DeviceId, Long> clientEstablishInFlight = new ConcurrentHashMap<>();
    /** 在途标记有效期：超过即视为回调丢失/卡死，允许重新拨号。 */
    private static final long CLIENT_ESTABLISH_IN_FLIGHT_TIMEOUT_MS = 120_000L;

    /**
     * 设备的档案与接入模式缓存（只用于兜底扫描）。
     * <p>
     * 兜底扫描每轮都会遍历全部 TCP 设备；没有这份缓存时，每台 SERVER 设备每分钟都要发一次
     * 阻塞式 {@code getDeviceById}。有了它，已知是 SERVER 档案的设备在 TTL 内可以不再查 Core。
     * 缓存带过期时间，事件丢失时最多 TTL 后也会重新核对一次，不影响自愈。
     */
    private final Map<DeviceId, TcpDeviceMode> tcpDeviceModes = new ConcurrentHashMap<>();
    private static final long TCP_DEVICE_MODE_TTL_MS = 600_000L;

    private record TcpDeviceMode(DeviceProfileId profileId, long verifiedAt) {}

    /**
     * TCP 会话断开后延迟多久标为非活跃（毫秒）。0 表示立即上报。
     * <p>
     * 短延迟用于闪断重连：设备断开后短时间内重连会被 {@link #cancelDisconnectInactivity} 取消，
     * 避免绿点在"立刻非活跃"和"重连又活跃"之间来回抖动。与 MQTT 的 disconnect_inactivity_delay_ms 同一套语义。
     */
    @Value("${transport.tcp.disconnect_inactivity_delay_ms:5000}")
    private long disconnectInactivityDelayMs;

    /**
     * CLIENT 会话兜底扫描周期（秒），0 或负数关闭。
     * <p>
     * 设备会话可能因分片判定抖动（设备被判定归另一节点，而该节点从不主动扫描）、鉴权失败后不再排重连
     * 等原因永久缺失，且没有任何事件能再触发建连。这里按固定周期把"本节点负责、无活会话、无待执行
     * 重连"的 CLIENT 设备重新拨号，保证断链能自愈。
     */
    @Value("${transport.tcp.client_session_watchdog_interval_sec:60}")
    private long clientSessionWatchdogIntervalSec;

    /** 待生效的"断开即非活跃"任务，按设备存；设备重连时取消。 */
    private final Map<DeviceId, ScheduledFuture<?>> pendingDisconnectInactivity = new ConcurrentHashMap<>();

    /**
     * 所有入站（SERVER）会话：含尚未写入 {@link #serverSessions} 的鉴权中连接。
     * 用于在监听端口解绑或设备/档案变更时主动断开；仅关闭 Netty 的 ServerChannel 不会自动关闭已接受的子 TCP 连接。
     */
    private final Set<TcpDeviceSession> inboundSessions = ConcurrentHashMap.newKeySet();

    @Autowired
    private SchedulerComponent scheduler;

    @Autowired
    @Lazy
    private TcpListenPortRegistry tcpListenPortRegistry;

    public TcpTransportContext(TransportDeviceProfileCache deviceProfileCache,
                               TransportService transportService,
                               TcpProtoTransportEntityService protoEntityService,
                               TcpTransportBalancingService balancingService,
                               TcpSourceBindingService tcpSourceBindingService,
                               TcpProtocolDeviceIdRegistry tcpProtocolDeviceIdRegistry,
                               TcpDeferredAuthCatalog tcpDeferredAuthCatalog,
                               TcpMessageProcessor tcpMessageProcessor,
                               @Lazy TcpTransportService tcpTransportService) {
        this.deviceProfileCache = deviceProfileCache;
        this.transportService = transportService;
        this.protoEntityService = protoEntityService;
        this.balancingService = balancingService;
        this.tcpSourceBindingService = tcpSourceBindingService;
        this.tcpProtocolDeviceIdRegistry = tcpProtocolDeviceIdRegistry;
        this.tcpDeferredAuthCatalog = tcpDeferredAuthCatalog;
        this.tcpMessageProcessor = tcpMessageProcessor;
        this.tcpTransportService = tcpTransportService;
    }
    @AfterStartUp(order = AfterStartUp.AFTER_TRANSPORT_SERVICE)
    public void fetchDevicesAndEstablishClientSessions() {
        log.info("Initializing TCP CLIENT mode device sessions");
        try {
            int batchIndex = 0;
            int batchSize = 512;
            boolean nextBatchExists = true;
            while (nextBatchExists) {
                TransportProtos.GetTcpDevicesResponseMsg response = protoEntityService.getTcpDevicesIds(batchIndex, batchSize);
                response.getIdsList().stream()
                        .map(id -> new DeviceId(UUID.fromString(id)))
                        .peek(allTcpDeviceIds::add)
                        .filter(deviceId -> balancingService.isManagedByCurrentTransport(deviceId.getId()))
                        .map(protoEntityService::getDeviceById)
                        .forEach(device -> getExecutor().execute(() -> {
                            if (device == null) {
                                return;
                            }
                            tcpDeviceModes.put(device.getId(), new TcpDeviceMode(device.getDeviceProfileId(), System.currentTimeMillis()));
                            if (isClientProfile(device)) {
                                establishClientDeviceSession(device);
                            }
                        }));
                nextBatchExists = response.getHasNextPage();
                batchIndex++;
            }
        } finally {
            // 拉取设备失败（Core 暂不可用等）也要启动兜底：已拿到的部分设备仍能继续自愈。
            scheduleClientSessionWatchdog();
        }
    }

    private void scheduleClientSessionWatchdog() {
        if (clientSessionWatchdogIntervalSec <= 0) {
            log.info("TCP CLIENT session watchdog disabled");
            return;
        }
        scheduler.scheduleWithFixedDelay(this::watchClientSessions,
                clientSessionWatchdogIntervalSec, clientSessionWatchdogIntervalSec, TimeUnit.SECONDS);
        log.info("TCP CLIENT session watchdog scheduled every {} s", clientSessionWatchdogIntervalSec);
    }

    /**
     * 兜底：把本节点负责、但既没有活会话也没有待执行重连任务的 CLIENT 设备重新拨号。
     * 正常断开会走 {@link #scheduleClientReconnect}，这里是它漏掉时的最后一道保障。
     * <p>
     * 兜底不是推翻档案上的重连策略：档案明确关闭重连、或已用尽配置的重连次数时不再拨号。
     */
    void watchClientSessions() {
        int reestablished = 0;
        for (DeviceId deviceId : new ArrayList<>(allTcpDeviceIds)) {
            try {
                if (!balancingService.isManagedByCurrentTransport(deviceId.getId())) {
                    continue;
                }
                if (hasLiveClientSession(deviceId) || clientReconnectTasks.containsKey(deviceId)) {
                    continue;
                }
                if (isClientEstablishInFlight(deviceId)) {
                    continue;
                }
                // 已知是 SERVER 档案的设备在 TTL 内直接跳过，避免每分钟为它发一次阻塞的 getDeviceById。
                TcpDeviceMode known = tcpDeviceModes.get(deviceId);
                if (known != null && System.currentTimeMillis() - known.verifiedAt() < TCP_DEVICE_MODE_TTL_MS) {
                    TcpDeviceProfileTransportConfiguration knownCfg = tcpConfigOfProfile(known.profileId());
                    if (knownCfg != null && knownCfg.getTcpTransportConnectMode() != TcpTransportConnectMode.CLIENT) {
                        continue;
                    }
                }
                Device device = protoEntityService.getDeviceById(deviceId);
                if (device == null) {
                    continue;
                }
                tcpDeviceModes.put(deviceId, new TcpDeviceMode(device.getDeviceProfileId(), System.currentTimeMillis()));
                TcpDeviceProfileTransportConfiguration cfg = tcpConfigOfProfile(device.getDeviceProfileId());
                if (cfg == null || cfg.getTcpTransportConnectMode() != TcpTransportConnectMode.CLIENT) {
                    continue;
                }
                if (cfg.isTcpOutboundReconnectDisabled()) {
                    continue;
                }
                int maxAttempts = cfg.getEffectiveTcpOutboundReconnectMaxAttempts();
                if (maxAttempts > 0) {
                    AtomicInteger failures = clientReconnectFailureCount.get(deviceId);
                    if (failures != null && failures.get() > maxAttempts) {
                        continue;
                    }
                }
                log.info("[{}] TCP client watchdog: no live session, re-establishing", deviceId);
                establishClientDeviceSession(device);
                reestablished++;
            } catch (Exception e) {
                // 单台设备的异常不能中断整轮扫描：否则列表靠前的坏设备会让后面的设备永远扫不到。
                log.warn("[{}] TCP client watchdog failed", deviceId, e);
            }
        }
        if (reestablished > 0) {
            log.info("TCP client watchdog re-established {} CLIENT session(s)", reestablished);
        }
    }

    private boolean isClientProfile(Device device) {
        TcpDeviceProfileTransportConfiguration cfg = tcpConfigOfProfile(device.getDeviceProfileId());
        return cfg != null && cfg.getTcpTransportConnectMode() == TcpTransportConnectMode.CLIENT;
    }

    private TcpDeviceProfileTransportConfiguration tcpConfigOfProfile(DeviceProfileId profileId) {
        if (profileId == null) {
            return null;
        }
        DeviceProfile profile = deviceProfileCache.get(profileId);
        if (profile == null || profile.getProfileData() == null
                || !(profile.getProfileData().getTransportConfiguration() instanceof TcpDeviceProfileTransportConfiguration cfg)) {
            return null;
        }
        return cfg;
    }

    private void forgetTcpDeviceProfiles(DeviceProfileId profileId) {
        if (profileId != null) {
            tcpDeviceModes.entrySet().removeIf(e -> profileId.equals(e.getValue().profileId()));
        }
    }
    public TcpDeferredAuthCatalog getDeferredAuthCatalog() {
        return tcpDeferredAuthCatalog;
    }

    public TcpDeviceSession newInboundDeviceSession() {
        return new TcpDeviceSession(UUID.randomUUID(), this, false);
    }

    /**
     * 该本地端口是否由某个档案声明的自定义监听端口；命中时入站连接在鉴权前即可按该档案分帧。
     * 共享默认端口与未知端口返回空。
     */
    public Optional<DeviceProfile> resolveInboundProfileForLocalPort(int localPort) {
        return tcpListenPortRegistry == null
                ? Optional.empty()
                : tcpListenPortRegistry.profileForListenPort(localPort);
    }

    /**
     * 该档案声明的自定义监听端口（服务端模式）；CLIENT 模式或没配返回 {@code null}。
     * <p>
     * 与 {@link #resolveInboundProfileForLocalPort(int)} 方向相反，且**不依赖端口注册表是否已热** ——
     * 延迟鉴权兜底要靠它判断"命中档案是不是本监听端口所属档案"。
     */
    public Integer resolveProfileListenPort(DeviceProfile profile) {
        if (profile == null || profile.getProfileData() == null
                || !(profile.getProfileData().getTransportConfiguration() instanceof TcpDeviceProfileTransportConfiguration cfg)) {
            return null;
        }
        return cfg.getTcpProfileServerBindPort();
    }
    public void afterSuccessfulAuth(ChannelHandlerContext ctx, TcpDeviceSession session, ValidateDeviceCredentialsResponse msg) {
        completeSessionRegistration(session, msg);
        if (!session.isOutboundClient() && session.getDeviceId() != null) {
            TcpDeviceSession oldSession = serverSessions.put(session.getDeviceId(), session);
            if (oldSession != null && oldSession != session) {
                log.info("[{}] Closing previous server session due to new inbound connection", session.getDeviceId());
                oldSession.close();
            }
        }
        // 重连了：别让上一次断开触发的"延迟非活跃"再把自己标成非活跃。
        cancelDisconnectInactivity(session.getDeviceId());
        session.endServerAuth();
        int readIdleSec = readIdleSecFromProfile(session.getDeviceProfile());
        ctx.channel().eventLoop().execute(() -> {
            TcpPipelineBuilder.replaceFramingIfNeeded(ctx.pipeline(),
                    session.getInboundPipelineFramingMode() != null ? session.getInboundPipelineFramingMode() : tcpTransportService.getServerAuthFramingMode(),
                    session.getInboundPipelineFramingMode() != null ? session.getInboundPipelineFixedFrameLength() : tcpTransportService.getServerAuthFixedFrameLength(),
                    session.getTcpTransportFramingMode(),
                    session.getTcpFixedFrameLengthForFraming(),
                    tcpTransportService.getMaxFrameLength());
            TcpPipelineBuilder.installReadIdleHandlerFirst(ctx.pipeline(), readIdleSec);
        });
    }
    /**
     * 出站 CLIENT：在 TCP 已激活后向 Core 注册会话并加入 {@link #clientSessions}。
     */
    public void finishOutboundTcpClientRegistration(TcpDeviceSession session) {
        if (!session.isOutboundClient() || session.getSessionInfo() != null) {
            return;
        }
        ValidateDeviceCredentialsResponse msg = session.takePendingOutboundCredentials();
        if (msg == null || !msg.hasDeviceInfo()) {
            return;
        }
        completeSessionRegistration(session, msg);
        TcpDeviceSession previous = clientSessions.put(session.getDeviceId(), session);
        endClientEstablish(session.getDeviceId());
        if (previous != null && previous != session) {
            // 兜底/并发路径可能拨出两条连接：新会话已就绪，旧的必须关掉，不能留下两条出站连接。
            log.info("[{}] Closing previous client session due to new outbound connection", session.getDeviceId());
            previous.close();
        }
        // 重连了：别让上一次断开触发的"延迟非活跃"再把自己标成非活跃。
        cancelDisconnectInactivity(session.getDeviceId());
    }

    private void completeSessionRegistration(TcpDeviceSession session, ValidateDeviceCredentialsResponse msg) {
        TransportProtos.SessionInfoProto sessionInfo = SessionInfoCreator.create(msg, this, session.getSessionId());
        transportService.registerAsyncSession(sessionInfo, session);
        transportService.process(sessionInfo, DefaultTransportService.SESSION_EVENT_MSG_OPEN, null);
        // TCP 会话一旦连上即记录一次活动，避免“刚连接就显示 inactive”。
        transportService.recordActivity(sessionInfo);
        transportService.process(sessionInfo, TransportProtos.SubscribeToAttributeUpdatesMsg.newBuilder()
                .setSessionType(TransportProtos.SessionType.ASYNC)
                .build(), TransportServiceCallback.EMPTY);
        transportService.process(sessionInfo, TransportProtos.SubscribeToRPCMsg.newBuilder()
                .setSessionType(TransportProtos.SessionType.ASYNC)
                .build(), TransportServiceCallback.EMPTY);
        session.setSessionInfo(sessionInfo);
        session.setDeviceInfo(msg.getDeviceInfo());
        session.setDeviceProfile(msg.getDeviceProfile());
        session.setCoreSessionReady(true);
        session.setConnected(true);
        transportService.lifecycleEvent(session.getTenantId(), session.getDeviceId(), ComponentLifecycleEvent.STARTED, true, null);
    }
    private void establishClientDeviceSession(Device device) {
        if (device == null) {
            return;
        }
        if (!beginClientEstablish(device.getId())) {
            log.debug("[{}] Skip TCP client establishment: another attempt is in flight", device.getId());
            return;
        }
        cancelClientReconnectTask(device.getId());
        log.info("Establishing TCP CLIENT session for device {}", device.getId());
        try {
            DeviceProfile deviceProfile = deviceProfileCache.get(device.getDeviceProfileId());
            DeviceCredentials credentials = protoEntityService.getDeviceCredentialsByDeviceId(device.getId());
            if (credentials.getCredentialsType() != DeviceCredentialsType.ACCESS_TOKEN) {
                log.warn("[{}] Expected ACCESS_TOKEN credentials", device.getId());
                endClientEstablish(device.getId());
                return;
            }
            TcpDeviceTransportConfiguration deviceCfg = (TcpDeviceTransportConfiguration) device.getDeviceData().getTransportConfiguration();
            TcpDeviceSession session = new TcpDeviceSession(UUID.randomUUID(), this, true);
            session.setDeviceProfile(deviceProfile);
            transportService.process(DeviceTransportType.TCP,
                    TransportProtos.ValidateDeviceTokenRequestMsg.newBuilder().setToken(credentials.getCredentialsId()).build(),
                    new TransportServiceCallback<>() {
                        @Override
                        public void onSuccess(ValidateDeviceCredentialsResponse msg) {
                            if (msg.hasDeviceInfo()) {
                                session.setDeviceInfo(msg.getDeviceInfo());
                                session.setDeviceProfile(msg.getDeviceProfile());
                                session.stashPendingOutboundCredentials(msg);
                                try {
                                    openOutboundConnection(device.getId(), session, deviceCfg.getHost(), deviceCfg.getPort());
                                } catch (Exception e) {
                                    // 拨号本身同步抛异常时不会走 onChannelClosed，这里要自己释放"在途"标记。
                                    log.warn("[{}] Failed to open outbound TCP connection", device.getId(), e);
                                    endClientEstablish(device.getId());
                                }
                            } else {
                                log.warn("[{}] TCP client auth failed", device.getId());
                                endClientEstablish(device.getId());
                            }
                        }
                        @Override
                        public void onError(Throwable e) {
                            log.warn("[{}] TCP client auth error", device.getId(), e);
                            transportService.lifecycleEvent(device.getTenantId(), device.getId(), ComponentLifecycleEvent.STARTED, false, e);
                            endClientEstablish(device.getId());
                        }
                    });
        } catch (Exception e) {
            log.warn("[{}] Failed to establish TCP CLIENT session", device.getId(), e);
            endClientEstablish(device.getId());
        }
    }
    private void openOutboundConnection(DeviceId deviceId, TcpDeviceSession session, String host, int port) {
        int readIdleSec = readIdleSecFromProfile(session.getDeviceProfile());
        Bootstrap b = new Bootstrap();
        b.group(tcpTransportService.getWorkerGroup())
                .channel(TcpNettyTransport.socketChannelClass())
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.SO_KEEPALIVE, true)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        TcpPipelineBuilder.installReadIdleHandlerFirst(ch.pipeline(), readIdleSec);
                        TcpPipelineBuilder.addFramingFirst(ch.pipeline(),
                                session.getTcpTransportFramingMode(),
                                tcpTransportService.getMaxFrameLength(),
                                session.getTcpFixedFrameLengthForFraming());
                        ch.pipeline().addLast(TcpPipelineBuilder.INBOUND_HANDLER_NAME,
                                new TcpInboundHandler(TcpTransportContext.this, session, true, false));
                    }
                });
        b.connect(host, port).addListener((ChannelFutureListener) future -> {
            if (!future.isSuccess()) {
                log.error("[{}] Outbound TCP connect failed to {}:{}", deviceId, host, port, future.cause());
                transportService.errorEvent(session.getTenantId(), deviceId, "tcpClientConnect", future.cause());
                onChannelClosed(session, future.cause());
            }
        });
    }

    private static int readIdleSecFromProfile(DeviceProfile profile) {
        if (profile == null || profile.getProfileData() == null
                || !(profile.getProfileData().getTransportConfiguration() instanceof TcpDeviceProfileTransportConfiguration)) {
            return 0;
        }
        return ((TcpDeviceProfileTransportConfiguration) profile.getProfileData().getTransportConfiguration())
                .getEffectiveTcpReadIdleTimeoutSec();
    }

    /** 档案的链路上鉴权模式；非 TCP 档案按 NONE 兜底（与 {@link TcpDeviceSession} 的取值口径一致）。 */
    private static TcpWireAuthenticationMode wireAuthModeOf(DeviceProfile profile) {
        if (profile == null || profile.getProfileData() == null
                || !(profile.getProfileData().getTransportConfiguration() instanceof TcpDeviceProfileTransportConfiguration ptc)) {
            return TcpWireAuthenticationMode.NONE;
        }
        return ptc.getTcpWireAuthenticationMode();
    }

    public void resetClientReconnectFailureCount(DeviceId deviceId) {
        clientReconnectFailureCount.remove(deviceId);
    }

    private void cancelClientReconnectTask(DeviceId deviceId) {
        ScheduledFuture<?> f = clientReconnectTasks.remove(deviceId);
        if (f != null) {
            f.cancel(false);
        }
    }

    private void scheduleClientReconnect(DeviceId deviceId) {
        if (hasLiveClientSession(deviceId)) {
            log.debug("[{}] Skip TCP outbound reconnect: session is already active", deviceId);
            return;
        }
        if (!balancingService.isManagedByCurrentTransport(deviceId.getId())) {
            // 设备被判定归另一节点管：本节点不再重连，交给对方。分片视图不一致时这里会静默丢设备，
            // 所以留一条日志便于排查；兜底由 {@link #watchClientSessions()} 负责。
            log.info("[{}] Skip TCP outbound reconnect: device is managed by another transport node", deviceId);
            return;
        }
        Device device = protoEntityService.getDeviceById(deviceId);
        if (device == null) {
            return;
        }
        DeviceProfile profile = deviceProfileCache.get(device.getDeviceProfileId());
        if (profile == null || profile.getProfileData() == null
                || !(profile.getProfileData().getTransportConfiguration() instanceof TcpDeviceProfileTransportConfiguration)) {
            return;
        }
        TcpDeviceProfileTransportConfiguration cfg = (TcpDeviceProfileTransportConfiguration) profile.getProfileData().getTransportConfiguration();
        if (cfg.getTcpTransportConnectMode() != TcpTransportConnectMode.CLIENT) {
            return;
        }
        if (cfg.isTcpOutboundReconnectDisabled()) {
            return;
        }
        int maxAttempts = cfg.getEffectiveTcpOutboundReconnectMaxAttempts();
        if (maxAttempts > 0) {
            int n = clientReconnectFailureCount.computeIfAbsent(deviceId, d -> new AtomicInteger(0)).incrementAndGet();
            if (n > maxAttempts) {
                // 保留计数：兜底扫描据此判断"已按配置放弃"，不能每 60 秒把上限重置掉。
                log.warn("[{}] TCP outbound reconnect stopped after {} failure(s) (max {})", deviceId, n, maxAttempts);
                return;
            }
        }
        int intervalSec = cfg.getEffectiveTcpOutboundReconnectIntervalSec();
        cancelClientReconnectTask(deviceId);
        ScheduledFuture<?> scheduled = scheduler.schedule(() -> {
            try {
                // 等重连的这 30 秒里新会话可能已经建好，别再重复拨号。
                if (hasLiveClientSession(deviceId)) {
                    log.debug("[{}] Skip TCP outbound reconnect task: session is already active", deviceId);
                    return;
                }
                Device reloaded = protoEntityService.getDeviceById(deviceId);
                if (reloaded != null && isClientProfile(reloaded)) {
                    establishClientDeviceSession(reloaded);
                }
            } catch (Exception e) {
                log.warn("[{}] TCP outbound reconnect task failed", deviceId, e);
            } finally {
                clientReconnectTasks.remove(deviceId);
            }
        }, intervalSec, TimeUnit.SECONDS);
        clientReconnectTasks.put(deviceId, scheduled);
        log.info("[{}] Scheduled TCP outbound reconnect in {} s", deviceId, intervalSec);
    }

    /**
     * 该设备是否已有活着的出站会话。旧会话异步关闭与新会话建立之间存在窗口，
     * 光看 {@link #clientSessions} 里有没有 key 不够，还要确认通道仍然 active。
     */
    private boolean hasLiveClientSession(DeviceId deviceId) {
        TcpDeviceSession current = clientSessions.get(deviceId);
        return current != null && current.isConnected()
                && current.getChannel() != null && current.getChannel().isActive();
    }

    private boolean isClientEstablishInFlight(DeviceId deviceId) {
        Long since = clientEstablishInFlight.get(deviceId);
        return since != null && System.currentTimeMillis() - since < CLIENT_ESTABLISH_IN_FLIGHT_TIMEOUT_MS;
    }

    /** @return true 表示本次调用获得建连权；false 表示已有建连在途（或刚刚超时重试过）。 */
    private boolean beginClientEstablish(DeviceId deviceId) {
        long now = System.currentTimeMillis();
        Long previous = clientEstablishInFlight.putIfAbsent(deviceId, now);
        if (previous == null) {
            return true;
        }
        if (now - previous < CLIENT_ESTABLISH_IN_FLIGHT_TIMEOUT_MS) {
            return false;
        }
        clientEstablishInFlight.put(deviceId, now);
        log.warn("[{}] Previous TCP client establishment did not finish in {} ms, retrying", deviceId, now - previous);
        return true;
    }

    private void endClientEstablish(DeviceId deviceId) {
        if (deviceId != null) {
            clientEstablishInFlight.remove(deviceId);
        }
    }

    public void onChannelClosed(TcpDeviceSession session, Throwable cause) {
        if (!session.beginCloseHandling()) {
            return;
        }
        if (!session.isOutboundClient()) {
            untrackInboundSession(session);
        }
        recordTcpSessionEndEvent(session, cause);
        TransportProtos.SessionInfoProto sessionInfo = session.getSessionInfo();
        if (sessionInfo != null) {
            transportService.process(sessionInfo, DefaultTransportService.SESSION_EVENT_MSG_CLOSED, null);
            transportService.deregisterSession(sessionInfo);
            transportService.lifecycleEvent(session.getTenantId(), session.getDeviceId(), ComponentLifecycleEvent.STOPPED, true,
                    cause != null ? cause : null);
        }
        if (session.getDeviceId() != null) {
            // 旧会话异步关闭时，同设备的新会话可能已经登记：只删自己，别把新会话从跟踪表里删掉。
            clientSessions.remove(session.getDeviceId(), session);
            serverSessions.remove(session.getDeviceId(), session);
        }
        session.setConnected(false);
        session.endServerAuth();
        // 断开即（延迟）非活跃：不这么做的话，TCP 断开后绿点要等 Core 的 60s 状态扫描或会话超时才灭。
        scheduleDisconnectInactivity(session);
        if (session.isOutboundClient() && session.getDeviceId() != null) {
            endClientEstablish(session.getDeviceId());
            scheduleClientReconnect(session.getDeviceId());
        }
    }

    /**
     * 断开后延迟上报设备非活跃（照 MQTT 的做法）。
     * <p>
     * 设备若在延迟窗口内重连，{@link #cancelDisconnectInactivity} 会取消这次上报；
     * 该设备还有别的活会话（例如新连接顶掉旧连接）时也不上报。
     * STOPPED 生命周期事件由 {@link #onChannelClosed} 负责，这里只补"设备非活跃"，不重复写事件。
     */
    public void scheduleDisconnectInactivity(TcpDeviceSession session) {
        var tenantId = session.getTenantId();
        var deviceId = session.getDeviceId();
        if (tenantId == null || deviceId == null) {
            return;
        }
        if (hasOtherConnectedSession(deviceId)) {
            cancelDisconnectInactivity(deviceId);
            return;
        }
        cancelDisconnectInactivity(deviceId);
        // 上报时带断开时刻：设备若在延迟窗口内重连到其它 transport 节点，
        // Core 会因该时间早于重连活动时间而丢弃，不会把刚上线的设备误标为非活跃。
        final long disconnectTs = System.currentTimeMillis();
        if (disconnectInactivityDelayMs <= 0) {
            transportService.reportDeviceInactivity(tenantId, deviceId, disconnectTs);
            return;
        }
        ScheduledFuture<?>[] holder = new ScheduledFuture<?>[1];
        holder[0] = scheduler.schedule(() -> {
            try {
                // 只有"这次断开"的任务还在 map 里才上报；重连已把它换掉/取消了就跳过。
                if (pendingDisconnectInactivity.remove(deviceId, holder[0])) {
                    log.debug("[{}] TCP session disconnected, reporting device inactivity", deviceId);
                    transportService.reportDeviceInactivity(tenantId, deviceId, disconnectTs);
                }
            } catch (Exception e) {
                log.warn("[{}] Failed to report TCP disconnect inactivity", deviceId, e);
            }
        }, disconnectInactivityDelayMs, TimeUnit.MILLISECONDS);
        pendingDisconnectInactivity.put(deviceId, holder[0]);
    }

    /** 设备重连（或已有别的活会话）时取消待生效的"断开即非活跃"。 */
    public void cancelDisconnectInactivity(DeviceId deviceId) {
        if (deviceId == null) {
            return;
        }
        ScheduledFuture<?> pending = pendingDisconnectInactivity.remove(deviceId);
        if (pending != null) {
            pending.cancel(false);
        }
    }

    private boolean hasOtherConnectedSession(DeviceId deviceId) {
        return clientSessions.containsKey(deviceId) || serverSessions.containsKey(deviceId);
    }

    /** 仅在实际异常时写入 ERROR；正常断开由 lifecycle STOPPED 记录。 */
    private void recordTcpSessionEndEvent(TcpDeviceSession session, Throwable cause) {
        if (cause == null || session.getDeviceId() == null || session.getTenantId() == null) {
            return;
        }
        transportService.errorEvent(session.getTenantId(), session.getDeviceId(), "tcpChannelError", cause);
    }

    public void onTcpSessionDeviceDeleted(TcpDeviceSession session) {
        session.close();
    }
    public void onTcpDeviceProfileUpdated(TcpDeviceSession session, DeviceProfile deviceProfile) {
        session.setDeviceProfile(deviceProfile);
    }
    public void onTcpDeviceUpdated(TcpDeviceSession session, Device device, Optional<DeviceProfile> deviceProfileOpt) {
        deviceProfileOpt.ifPresent(session::setDeviceProfile);
    }

    private void closeServerSessionIfExists(DeviceId deviceId) {
        TcpDeviceSession serverSession = serverSessions.remove(deviceId);
        if (serverSession != null) {
            log.info("[{}] Closing server session due to device/profile update", deviceId);
            serverSession.close();
        }
    }

    /**
     * 登记入站会话（含鉴权完成前），便于在端口解绑或配置变更时主动 {@link TcpDeviceSession#close()}。
     */
    public void trackInboundSession(TcpDeviceSession session) {
        inboundSessions.add(session);
    }

    public void untrackInboundSession(TcpDeviceSession session) {
        inboundSessions.remove(session);
    }

    /**
     * 解绑专用本地端口之前调用：Netty 关闭 {@code ServerChannel} 后，已 accept 的子 TCP 连接仍可能保持打开。
     */
    public void closeInboundSessionsOnLocalPort(int localPort) {
        for (TcpDeviceSession s : new ArrayList<>(inboundSessions)) {
            Channel ch = s.getChannel();
            if (ch == null || !ch.isOpen()) {
                continue;
            }
            SocketAddress la = ch.localAddress();
            if (la instanceof InetSocketAddress isa && isa.getPort() == localPort) {
                log.info("[{}] Closing inbound TCP on local port {} (dedicated listen stopping)", s.getSessionId(), localPort);
                s.close();
            }
        }
    }

    private void closeInboundSessionsForDeviceProfile(DeviceProfile profile) {
        if (profile == null || profile.getId() == null) {
            return;
        }
        for (TcpDeviceSession s : new ArrayList<>(inboundSessions)) {
            DeviceProfile sp = s.getDeviceProfile();
            if (sp != null && profile.getId().equals(sp.getId())) {
                log.info("[{}] Closing inbound TCP due to device profile update ({})", s.getSessionId(), profile.getId());
                s.close();
            }
        }
    }

    /**
     * 设备被修改后，只关闭它自己的入站会话，让设备按新配置重新鉴权。
     * <p>早先这里还有一段"会话档案 ≠ 本设备档案就关"的判断，会把同一租户下**其它档案**的
     * 在线设备一起踢下线，已删除。
     */
    private void closeInboundSessionsAffectedByDeviceUpdate(Device device) {
        if (device.getDeviceData() == null
                || !(device.getDeviceData().getTransportConfiguration() instanceof TcpDeviceTransportConfiguration)) {
            return;
        }
        for (TcpDeviceSession s : new ArrayList<>(inboundSessions)) {
            if (s.getDeviceId() != null && s.getDeviceId().equals(device.getId())) {
                log.info("[{}] Closing inbound TCP due to device update", s.getSessionId());
                s.close();
            }
        }
    }

    @EventListener(DeviceProfileUpdatedEvent.class)
    public void onDeviceProfileUpdatedForInbound(DeviceProfileUpdatedEvent event) {
        DeviceProfile p = event.getDeviceProfile();
        if (p == null || p.getTransportType() != DeviceTransportType.TCP) {
            return;
        }
        // 档案的接入模式可能改了（SERVER ↔ CLIENT），兜底扫描的档案缓存必须失效。
        forgetTcpDeviceProfiles(p.getId());
        closeInboundSessionsForDeviceProfile(p);
    }

    @EventListener(DeviceUpdatedEvent.class)
    public void onDeviceUpdatedOrCreated(DeviceUpdatedEvent event) {
        Device device = event.getDevice();
        DeviceTransportType transportType = Optional.ofNullable(device.getDeviceData().getTransportConfiguration())
                .map(DeviceTransportConfiguration::getType)
                .orElse(null);
        if (transportType == DeviceTransportType.TCP) {
            tcpDeviceModes.put(device.getId(), new TcpDeviceMode(device.getDeviceProfileId(), System.currentTimeMillis()));
        } else {
            tcpDeviceModes.remove(device.getId());
        }
        if (!allTcpDeviceIds.contains(device.getId())) {
            if (transportType != DeviceTransportType.TCP) {
                return;
            }
            allTcpDeviceIds.add(device.getId());
            if (balancingService.isManagedByCurrentTransport(device.getId().getId()) && isClientProfile(device)) {
                establishClientDeviceSession(device);
            }
        } else {
            if (balancingService.isManagedByCurrentTransport(device.getId().getId())) {
                TcpDeviceSession session = clientSessions.get(device.getId());
                if (transportType == DeviceTransportType.TCP && isClientProfile(device)) {
                    if (session != null) {
                        session.close();
                        clientSessions.remove(device.getId(), session);
                    }
                    establishClientDeviceSession(device);
                } else if (session != null) {
                    session.close();
                    clientSessions.remove(device.getId(), session);
                }
            }
            closeServerSessionIfExists(device.getId());
            closeInboundSessionsAffectedByDeviceUpdate(device);
        }
    }

    @EventListener
    public void onTcpTransportListChanged(TcpTransportListChangedEvent event) {
        log.trace("TCP transport list changed, refreshing client sessions");
        List<DeviceId> deleted = new LinkedList<>();
        for (DeviceId deviceId : allTcpDeviceIds) {
            if (balancingService.isManagedByCurrentTransport(deviceId.getId())) {
                if (!clientSessions.containsKey(deviceId)) {
                    Device device = protoEntityService.getDeviceById(deviceId);
                    if (device != null) {
                        tcpDeviceModes.put(deviceId, new TcpDeviceMode(device.getDeviceProfileId(), System.currentTimeMillis()));
                    }
                    if (device != null && isClientProfile(device)) {
                        establishClientDeviceSession(device);
                    } else {
                        deleted.add(deviceId);
                    }
                }
            } else {
                Optional.ofNullable(clientSessions.remove(deviceId)).ifPresent(TcpDeviceSession::close);
            }
        }
        allTcpDeviceIds.removeAll(deleted);
        deleted.forEach(tcpDeviceModes::remove);
    }
    /**
     * 每收到一帧已分帧的业务数据即记活动，与 JSON/模板解析是否成功无关。
     * 否则 RAW_BYTES / 协议模板未命中时不会走 {@code transportService.process(...)}，设备会一直不活跃。
     */
    public void recordUplinkFrameActivity(TcpDeviceSession session) {
        if (session == null || !session.isCoreSessionReady()) {
            return;
        }
        TransportProtos.SessionInfoProto sessionInfo = session.getSessionInfo();
        if (sessionInfo != null) {
            transportService.recordActivity(sessionInfo);
        }
    }

    /**
     * 会话就绪后处理一帧上行（帧已由 pipeline 的分帧器切好）。
     * <p>
     * 鉴权成功后补处理「触发鉴权的那一帧」也走这里 —— 与后续帧**完全同一条路**，
     * 否则这一帧的数据白丢。
     */
    public void processUplinkFrame(TcpDeviceSession session, byte[] data) {
        if (session == null || data == null) {
            return;
        }
        recordUplinkFrameActivity(session);
        session.processIncomingJsonLine(TcpPayloadUtil.decodePayloadBytes(session.getPayloadDataType(), data));
    }

    public TcpProtoTransportEntityService getProtoEntityService() {
        return protoEntityService;
    }
    public Collection<TcpDeviceSession> getClientSessions() {
        return clientSessions.values();
    }

    /**
     * SERVER 入站：若远端 IP 已绑定且配置文件为 {@link TcpWireAuthenticationMode#NONE}，则在 Core 侧静默校验访问令牌并注册会话。
     *
     * @return true 表示已走异步注册，此时须保持 autoRead=false 直至回调中打开
     */
    public boolean startServerWireAuth(ChannelHandlerContext ctx, TcpDeviceSession session) {
        DeviceProfile bound = session.getDeviceProfile();
        // 本端口所属档案不是 NONE 鉴权时，绝不走"按源 IP 认领"；绑定按 (档案, 源 IP) 隔离，
        // 同一源 IP 连到不同 SERVER 档案端口的连接不会互相抢设备。
        if (bound != null && wireAuthModeOf(bound) != TcpWireAuthenticationMode.NONE) {
            return false;
        }
        var deviceIdOpt = tcpSourceBindingService.findDeviceIdForRemoteAddress(bound, TcpProxyProtocolHandler.resolve(ctx.channel()));
        if (deviceIdOpt.isEmpty()) {
            return false;
        }
        Device device = protoEntityService.getDeviceById(deviceIdOpt.get());
        if (device == null) {
            return false;
        }
        DeviceProfile profile = deviceProfileCache.get(device.getDeviceProfileId());
        // 候选设备必须就是本端口所属档案的设备（NONE 档案之间也不能跨档案认领）
        if (bound != null && (profile == null || !bound.getId().equals(profile.getId()))) {
            return false;
        }
        if (!sourceHostMatchesIfRequired(device, TcpProxyProtocolHandler.resolve(ctx.channel()))) {
            log.warn("[{}] TCP NONE: sourceHost mismatch, closing", device.getId());
            ctx.close();
            return true;
        }
        if (profile == null || profile.getProfileData() == null
                || !(profile.getProfileData().getTransportConfiguration() instanceof TcpDeviceProfileTransportConfiguration)) {
            return false;
        }
        TcpDeviceProfileTransportConfiguration ptc = (TcpDeviceProfileTransportConfiguration) profile.getProfileData().getTransportConfiguration();
        if (ptc.getTcpWireAuthenticationMode() != TcpWireAuthenticationMode.NONE) {
            return false;
        }
        DeviceCredentials cred = protoEntityService.getDeviceCredentialsByDeviceId(device.getId());
        if (cred.getCredentialsType() != DeviceCredentialsType.ACCESS_TOKEN) {
            return false;
        }
        session.setDeviceProfile(profile);
        transportService.process(DeviceTransportType.TCP,
                TransportProtos.ValidateDeviceTokenRequestMsg.newBuilder().setToken(cred.getCredentialsId()).build(),
                new TransportServiceCallback<>() {
                    @Override
                    public void onSuccess(ValidateDeviceCredentialsResponse response) {
                        if (!response.hasDeviceInfo()) {
                            log.warn("[{}] NONE wire auth: Core rejected credentials", device.getId());
                            ctx.close();
                            return;
                        }
                        ctx.channel().eventLoop().execute(() -> {
                            afterSuccessfulAuth(ctx, session, response);
                            ctx.channel().config().setAutoRead(true);
                            session.endServerAuth();
                            // 触发鉴权的那一帧、以及鉴权往返期间到达的其它帧，全都按序补处理 ——
                            // 不补的话它们会白丢（都已入队，见 TcpDeviceSession#enqueueUnauthFrame）。
                            for (byte[] pending : session.takePendingUnauthFrames()) {
                                try {
                                    processUplinkFrame(session, pending);
                                } catch (Exception e) {
                                    log.warn("[{}] Failed to process a frame that was queued before wire auth",
                                            session.getSessionId(), e);
                                }
                            }
                        });
                    }
                    @Override
                    public void onError(Throwable e) {
                        log.warn("[{}] NONE wire auth error", device.getId(), e);
                        session.endServerAuth();
                        ctx.close();
                    }
                });
        return true;
    }

    /**
     * SERVER {@link TcpWireAuthenticationMode#DEFERRED_PAYLOAD_DEVICE_ID}：
     * 在 Core 会话注册前对每一帧按档案解析；本帧无身份字段则丢弃并等待；有字段则以协议设备号
     * （由设备传输配置 {@code tcpWireAuthPayloadDeviceId} 在全量设备中定位到 TB 设备）取该设备 ACCESS_TOKEN 注册。
     */
    public void completeDeferredWireAuthServerAuth(ChannelHandlerContext ctx, TcpDeviceSession session, byte[] rawFrame) {
        completeDeferredWireAuthServerAuth(ctx, session, rawFrame, session.getDeviceProfile());
    }

    /**
     * 共享端口下鉴权前会话没有档案：由 {@link TcpDeferredAuthCatalog} 按帧里命中的"已配置延迟鉴权键"
     * 反推档案后调用本入口（档案会被提前绑定到会话，供解析负载与后续按档案切换分帧使用）。
     */
    public void completeDeferredWireAuthServerAuth(ChannelHandlerContext ctx, TcpDeviceSession session, byte[] rawFrame,
                                                   DeviceProfile profile) {
        if (profile == null || profile.getProfileData() == null
                || !(profile.getProfileData().getTransportConfiguration() instanceof TcpDeviceProfileTransportConfiguration ptc)) {
            log.warn("[{}] Deferred payload wire auth requires inbound session bound to device profile",
                    session.getSessionId());
            session.endServerAuth();
            ctx.close();
            return;
        }
        if (ptc.getTcpWireAuthenticationMode() != TcpWireAuthenticationMode.DEFERRED_PAYLOAD_DEVICE_ID) {
            log.warn("[{}] inbound handler expected deferred payload wire auth mode", session.getSessionId());
            session.endServerAuth();
            ctx.close();
            return;
        }
        session.setDeviceProfile(profile);
        Optional<String> fieldValueOpt = tcpMessageProcessor.extractDeferredWireAuthAccessToken(profile, session, rawFrame);
        if (fieldValueOpt.isEmpty() || StringUtils.isBlank(fieldValueOpt.get())) {
            log.debug("[{}] Deferred wire auth: identity field absent in this frame, waiting for next frame", session.getSessionId());
            return;
        }
        if (!session.tryBeginServerAuth()) {
            log.debug("[{}] Deferred wire auth: validation already in progress, skip this frame", session.getSessionId());
            return;
        }
        String fieldValue = fieldValueOpt.get().trim();
        Optional<DeviceId> deviceIdOpt = tcpProtocolDeviceIdRegistry.findByProtocolDeviceId(profile.getId(), fieldValue);
        if (deviceIdOpt.isEmpty()) {
            log.warn("[{}] DEFERRED_PAYLOAD_DEVICE_ID: no TB device for payload device id [{}]",
                    session.getSessionId(), fieldValue);
            session.endServerAuth();
            ctx.close();
            return;
        }
        Device device = protoEntityService.getDeviceById(deviceIdOpt.get());
        if (device == null) {
            log.warn("[{}] DEFERRED_PAYLOAD_DEVICE_ID: resolved device id {} not found", session.getSessionId(), deviceIdOpt.get());
            session.endServerAuth();
            ctx.close();
            return;
        }
        // 身份已由负载中的协议设备号确定，不再校验 sourceHost。
        DeviceCredentials cred = protoEntityService.getDeviceCredentialsByDeviceId(device.getId());
        if (cred.getCredentialsType() != DeviceCredentialsType.ACCESS_TOKEN) {
            log.warn("[{}] DEFERRED_PAYLOAD_DEVICE_ID: device {} has no ACCESS_TOKEN credentials", session.getSessionId(), device.getId());
            session.endServerAuth();
            ctx.close();
            return;
        }
        submitDeferredAccessTokenValidation(ctx, session, rawFrame, cred.getCredentialsId());
    }

    private void submitDeferredAccessTokenValidation(ChannelHandlerContext ctx, TcpDeviceSession session, byte[] rawFrame, String accessToken) {
        transportService.process(DeviceTransportType.TCP,
                TransportProtos.ValidateDeviceTokenRequestMsg.newBuilder().setToken(accessToken).build(),
                new TransportServiceCallback<>() {
                    @Override
                    public void onSuccess(ValidateDeviceCredentialsResponse msg) {
                        if (!msg.hasDeviceInfo()) {
                            log.warn("[{}] Deferred wire auth: Core rejected credentials", session.getSessionId());
                            session.endServerAuth();
                            ctx.close();
                            return;
                        }
                        ctx.channel().eventLoop().execute(() -> {
                            session.setDeviceInfo(msg.getDeviceInfo());
                            session.setDeviceProfile(msg.getDeviceProfile());
                            session.setDeviceWireAuthenticated(true);
                            afterSuccessfulAuth(ctx, session, msg);
                            tcpMessageProcessor.replayDeferredUplinkAfterAuth(session, rawFrame);
                            recordUplinkFrameActivity(session);
                        });
                    }

                    @Override
                    public void onError(Throwable e) {
                        log.warn("[{}] Deferred wire auth: validate error", session.getSessionId(), e);
                        session.endServerAuth();
                        ctx.close();
                    }
                });
    }

private boolean sourceHostMatchesIfRequired(Device device, SocketAddress remote) {
        if (device.getDeviceData() == null || !(device.getDeviceData().getTransportConfiguration() instanceof TcpDeviceTransportConfiguration)) {
            return true;
        }
        TcpDeviceTransportConfiguration dtc = (TcpDeviceTransportConfiguration) device.getDeviceData().getTransportConfiguration();
        if (StringUtils.isBlank(dtc.getSourceHost())) {
            return true;
        }
        if (!(remote instanceof InetSocketAddress)) {
            return false;
        }
        try {
            String expected = InetAddress.getByName(dtc.getSourceHost().trim()).getHostAddress();
            String actual = ((InetSocketAddress) remote).getAddress().getHostAddress();
            return expected.equals(actual);
        } catch (UnknownHostException e) {
            log.warn("[{}] Invalid sourceHost {}", device.getId(), dtc.getSourceHost());
            return false;
        }
    }

}