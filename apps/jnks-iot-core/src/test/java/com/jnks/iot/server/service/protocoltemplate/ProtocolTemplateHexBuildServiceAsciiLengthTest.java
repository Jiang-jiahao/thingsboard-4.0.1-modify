package com.jnks.iot.server.service.protocoltemplate;

import com.jnks.iot.server.common.data.device.profile.ProtocolTemplateBundle;
import com.jnks.iot.server.common.data.device.profile.ProtocolTemplateCommandDefinition;
import com.jnks.iot.server.common.data.device.profile.ProtocolTemplateCommandDirection;
import com.jnks.iot.server.common.data.device.profile.ProtocolTemplateDefinition;
import com.jnks.iot.server.common.data.device.profile.TcpHexChecksumDefinition;
import com.jnks.iot.server.common.data.device.profile.TcpHexFieldDefinition;
import com.jnks.iot.server.common.data.device.profile.TcpHexValueType;
import com.jnks.iot.server.common.data.id.TenantId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;

@ExtendWith(MockitoExtension.class)
class ProtocolTemplateHexBuildServiceAsciiLengthTest {

    private static final TenantId TENANT_ID = new TenantId(UUID.fromString("11111111-1111-1111-1111-111111111111"));
    private static final UUID BUNDLE_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");
    private static final String TEMPLATE_ID = "ascii_len_dl";

    @Mock DefaultProtocolTemplateBundleService bundleService;

    @Test
    void writesAsciiZeroPaddedPayloadLengthForUtf8LengthField() {
        String json = "{\"sUUID\":\"abc\"}";
        ProtocolTemplateBundle bundle = bundle(
                List.of(
                        uintField("cmdSlot", 0, TcpHexValueType.UINT8, false),
                        utf8FixedField("bodyLen", 1, 5, false),
                        utf8ToEndField("jsonText", 6, true)),
                command(1, "bodyLen"));
        ProtocolTemplateHexBuildService service = serviceWith(bundle);

        ProtocolTemplateHexBuildResult result = build(service,
                Map.of("jsonText", json));

        String expected = "01" + "3030303135"
                + java.util.HexFormat.of().formatHex(json.getBytes(StandardCharsets.UTF_8));
        assertThat(result.isSuccess()).as(String.valueOf(result.getErrorMessage())).isTrue();
        assertThat(result.getHex()).isEqualTo(expected);
    }

    @Test
    void writesAsciiZeroPaddedTotalFrameLengthForUtf8LengthField() {
        ProtocolTemplateDefinition template = template(0, TcpHexValueType.UINT8);
        TcpHexFieldDefinition total = utf8FixedField("totalLen", 1, 4, false);
        total.setAutoDownlinkTotalFrameLength(true);
        TcpHexFieldDefinition data = uintField("data", 5, TcpHexValueType.UINT8, false);
        template.setHexProtocolFields(List.of(
                uintField("cmdSlot", 0, TcpHexValueType.UINT8, false),
                total,
                data));
        ProtocolTemplateCommandDefinition cmd = new ProtocolTemplateCommandDefinition();
        cmd.setTemplateId(TEMPLATE_ID);
        cmd.setName("payload");
        cmd.setCommandValue(1);
        cmd.setMatchValueType(TcpHexValueType.UINT8);
        cmd.setDirection(ProtocolTemplateCommandDirection.DOWNLINK);
        ProtocolTemplateHexBuildService service = serviceWith(bundle(List.of(template), List.of(cmd)));

        ProtocolTemplateHexBuildResult result = build(service, Map.of("data", 7));

        assertThat(result.isSuccess()).as(String.valueOf(result.getErrorMessage())).isTrue();
        assertThat(result.getHex()).isEqualTo("013030303607");
    }

    private static ProtocolTemplateBundle bundle(List<TcpHexFieldDefinition> fields,
                                                 ProtocolTemplateCommandDefinition cmd) {
        return bundle(List.of(template(fields)), List.of(cmd));
    }

    private static ProtocolTemplateBundle bundle(List<ProtocolTemplateDefinition> templates,
                                                 List<ProtocolTemplateCommandDefinition> commands) {
        ProtocolTemplateBundle bundle = new ProtocolTemplateBundle();
        bundle.setId(BUNDLE_ID.toString());
        bundle.setProtocolTemplates(templates);
        bundle.setProtocolCommands(commands);
        return bundle;
    }

    private static ProtocolTemplateDefinition template(List<TcpHexFieldDefinition> fields) {
        ProtocolTemplateDefinition template = template(0, TcpHexValueType.UINT8);
        template.setHexProtocolFields(fields);
        return template;
    }

    private static ProtocolTemplateDefinition template(int commandOffset, TcpHexValueType matchType) {
        ProtocolTemplateDefinition template = new ProtocolTemplateDefinition();
        template.setId(TEMPLATE_ID);
        template.setCommandByteOffset(commandOffset);
        template.setCommandMatchWidth(matchType.getFixedByteLength() == 1 ? 1 : 4);
        TcpHexChecksumDefinition none = new TcpHexChecksumDefinition();
        none.setType("NONE");
        template.setChecksum(none);
        return template;
    }

    private static ProtocolTemplateCommandDefinition command(int value, String lengthKey) {
        ProtocolTemplateCommandDefinition cmd = new ProtocolTemplateCommandDefinition();
        cmd.setTemplateId(TEMPLATE_ID);
        cmd.setName("payload");
        cmd.setCommandValue(value);
        cmd.setMatchValueType(TcpHexValueType.UINT8);
        cmd.setDirection(ProtocolTemplateCommandDirection.DOWNLINK);
        cmd.setDownlinkPayloadLengthAuto(true);
        cmd.setDownlinkPayloadLengthFieldKey(lengthKey);
        return cmd;
    }

    private static TcpHexFieldDefinition uintField(String key, int offset, TcpHexValueType type, boolean counts) {
        TcpHexFieldDefinition f = new TcpHexFieldDefinition();
        f.setKey(key);
        f.setByteOffset(offset);
        f.setValueType(type);
        f.setIncludeInDownlinkPayloadLength(counts);
        return f;
    }

    private static TcpHexFieldDefinition utf8FixedField(String key, int offset, int width, boolean counts) {
        TcpHexFieldDefinition f = new TcpHexFieldDefinition();
        f.setKey(key);
        f.setByteOffset(offset);
        f.setValueType(TcpHexValueType.BYTES_AS_UTF8);
        f.setByteLength(width);
        f.setIncludeInDownlinkPayloadLength(counts);
        return f;
    }

    private static TcpHexFieldDefinition utf8ToEndField(String key, int offset, boolean counts) {
        TcpHexFieldDefinition f = new TcpHexFieldDefinition();
        f.setKey(key);
        f.setByteOffset(offset);
        f.setValueType(TcpHexValueType.BYTES_AS_UTF8);
        f.setByteLengthEndTrim(0);
        f.setIncludeInDownlinkPayloadLength(counts);
        return f;
    }

    private ProtocolTemplateHexBuildService serviceWith(ProtocolTemplateBundle bundle) {
        given(bundleService.findById(eq(TENANT_ID), any(UUID.class))).willReturn(Optional.of(bundle));
        return new ProtocolTemplateHexBuildService(bundleService);
    }

    private ProtocolTemplateHexBuildResult build(ProtocolTemplateHexBuildService service, Map<String, Object> values) {
        ProtocolTemplateHexBuildRequest request = new ProtocolTemplateHexBuildRequest();
        request.setBundleId(BUNDLE_ID.toString());
        request.setCommandValue(1L);
        request.setCommandName("payload");
        request.setValues(values);
        return service.build(TENANT_ID, request);
    }
}
