package com.jnks.iot.server.dao.role;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import com.jnks.iot.server.common.data.EntityType;
import com.jnks.iot.server.common.data.id.EntityId;
import com.jnks.iot.server.common.data.id.HasId;
import com.jnks.iot.server.common.data.id.RoleId;
import com.jnks.iot.server.common.data.id.TenantId;
import com.jnks.iot.server.common.data.page.PageData;
import com.jnks.iot.server.common.data.page.PageLink;
import com.jnks.iot.server.common.data.role.Role;
import com.jnks.iot.server.dao.entity.AbstractEntityService;
import com.jnks.iot.server.dao.eventsourcing.DeleteEntityEvent;
import com.jnks.iot.server.dao.eventsourcing.SaveEntityEvent;
import com.jnks.iot.server.dao.service.DataValidator;

import java.util.List;
import java.util.Optional;

import static com.jnks.iot.server.dao.service.Validator.validateId;

@Service
@Slf4j
public class RoleServiceImpl extends AbstractEntityService implements RoleService {

    private static final String INCORRECT_ROLE_ID = "Incorrect roleId ";

    private final RoleDao roleDao;
    private final DataValidator<Role> roleValidator;

    public RoleServiceImpl(RoleDao roleDao, DataValidator<Role> roleValidator) {
        this.roleDao = roleDao;
        this.roleValidator = roleValidator;
    }

    @Override
    public Role findRoleById(TenantId tenantId, RoleId roleId) {
        validateId(roleId.getId(), id -> INCORRECT_ROLE_ID + id);
        return roleDao.findById(tenantId, roleId);
    }

    @Override
    public Role findRoleByTenantIdAndName(TenantId tenantId, String name) {
        return roleDao.findByTenantIdAndName(tenantId, name);
    }

    @Override
    public List<Role> findRolesByTenantId(TenantId tenantId) {
        return roleDao.findByTenantId(tenantId);
    }

    @Override
    public PageData<Role> findRolesByTenantId(TenantId tenantId, PageLink pageLink) {
        if (pageLink == null) {
            throw new IllegalArgumentException(INCORRECT_PAGE_LINK);
        }
        return roleDao.findAllByTenantId(tenantId, pageLink);
    }

    @Transactional
    @Override
    public Role saveRole(TenantId tenantId, Role role) {
        log.trace("Executing saveRole [{}]", role);
        Role oldRole = roleValidator.validate(role, Role::getTenantId);
        if (oldRole != null) {
            role.setCreatedTime(oldRole.getCreatedTime());
        }
        Role savedRole = roleDao.save(tenantId, role);
        eventPublisher.publishEvent(SaveEntityEvent.builder()
                .tenantId(savedRole.getTenantId())
                .entityId(savedRole.getId())
                .created(oldRole == null)
                .oldEntity(oldRole)
                .entity(savedRole)
                .build());
        return savedRole;
    }

    @Transactional
    @Override
    public void deleteRole(TenantId tenantId, Role role) {
        validateId(role.getId().getId(), id -> INCORRECT_ROLE_ID + id);
        roleDao.removeById(tenantId, role.getUuidId());
        eventPublisher.publishEvent(DeleteEntityEvent.builder()
                .tenantId(tenantId)
                .entityId(role.getId())
                .entity(role)
                .build());
    }

    @Override
    public boolean roleExists(TenantId tenantId, RoleId roleId) {
        return roleDao.findById(tenantId, roleId) != null;
    }

    @Override
    public Optional<HasId<?>> findEntity(TenantId tenantId, EntityId entityId) {
        return Optional.ofNullable(findRoleById(tenantId, new RoleId(entityId.getId())));
    }

    @Override
    public EntityType getEntityType() {
        return EntityType.ROLE;
    }

}
