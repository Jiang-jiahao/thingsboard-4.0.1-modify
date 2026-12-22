package com.jnks.iot.server.dao.model.sql;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.persistence.Column;
import jakarta.persistence.Convert;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import lombok.Data;
import lombok.EqualsAndHashCode;
import org.hibernate.annotations.JdbcType;
import org.hibernate.dialect.PostgreSQLJsonPGObjectJsonbType;
import com.jnks.iot.common.util.JacksonUtil;
import com.jnks.iot.server.common.data.id.RoleId;
import com.jnks.iot.server.common.data.id.TenantId;
import com.jnks.iot.server.common.data.role.Role;
import com.jnks.iot.server.common.data.role.RoleAction;
import com.jnks.iot.server.common.data.role.RoleModule;
import com.jnks.iot.server.dao.model.BaseEntity;
import com.jnks.iot.server.dao.model.BaseVersionedEntity;
import com.jnks.iot.server.dao.model.ModelConstants;
import com.jnks.iot.server.dao.util.mapping.JsonConverter;

import java.util.Map;
import java.util.Set;
import java.util.UUID;

@Data
@EqualsAndHashCode(callSuper = true)
@Entity
@Table(name = ModelConstants.ROLE_TABLE_NAME)
public class RoleEntity extends BaseVersionedEntity<Role> implements BaseEntity<Role> {

    private static final TypeReference<Map<RoleModule, Set<RoleAction>>> PERMISSIONS_TYPE =
            new TypeReference<>() {
            };

    @Column(name = ModelConstants.ROLE_TENANT_ID_COLUMN)
    private UUID tenantId;

    @Column(name = ModelConstants.ROLE_NAME_COLUMN)
    private String name;

    @Column(name = ModelConstants.ROLE_DESCRIPTION_COLUMN)
    private String description;

    @Convert(converter = JsonConverter.class)
    @JdbcType(PostgreSQLJsonPGObjectJsonbType.class)
    @Column(name = ModelConstants.ROLE_PERMISSIONS_COLUMN)
    private JsonNode permissions;

    public RoleEntity() {
    }

    public RoleEntity(Role role) {
        super(role);
        if (role.getTenantId() != null) {
            this.tenantId = role.getTenantId().getId();
        }
        this.name = role.getName();
        this.description = role.getDescription();
        if (role.getPermissions() != null) {
            this.permissions = JacksonUtil.valueToTree(role.getPermissions());
        }
    }

    @Override
    public Role toData() {
        Role role = new Role(new RoleId(this.getUuid()));
        role.setCreatedTime(createdTime);
        role.setVersion(version);
        if (tenantId != null) {
            role.setTenantId(TenantId.fromUUID(tenantId));
        }
        role.setName(name);
        role.setDescription(description);
        if (permissions != null) {
            role.setPermissions(JacksonUtil.convertValue(permissions, PERMISSIONS_TYPE));
        }
        return role;
    }

}
