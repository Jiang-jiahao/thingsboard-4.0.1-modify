package com.jnks.iot.server.common.data.id;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.swagger.v3.oas.annotations.media.Schema;
import com.jnks.iot.server.common.data.EntityType;

import java.util.UUID;

@Schema
public class RoleId extends UUIDBased implements EntityId {

    private static final long serialVersionUID = 1L;

    @JsonCreator
    public RoleId(@JsonProperty("id") UUID id) {
        super(id);
    }

    public static RoleId fromString(String roleId) {
        return new RoleId(UUID.fromString(roleId));
    }

    @Schema(requiredMode = Schema.RequiredMode.REQUIRED, description = "string", example = "ROLE", allowableValues = "ROLE")
    @Override
    public EntityType getEntityType() {
        return EntityType.ROLE;
    }

}
