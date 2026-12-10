package com.jnks.iot.server.dao.service.validator;

import org.springframework.stereotype.Component;
import com.jnks.iot.server.common.data.id.TenantId;
import com.jnks.iot.server.common.data.role.Role;
import com.jnks.iot.server.dao.exception.DataValidationException;
import com.jnks.iot.server.dao.role.RoleDao;
import com.jnks.iot.server.dao.service.DataValidator;

@Component
public class RoleDataValidator extends DataValidator<Role> {

    private final RoleDao roleDao;

    public RoleDataValidator(RoleDao roleDao) {
        this.roleDao = roleDao;
    }

    @Override
    protected void validateDataImpl(TenantId tenantId, Role role) {
        if (role.getTenantId() == null || role.getTenantId().isNullUid()) {
            throw new DataValidationException("Role should be assigned to a tenant!");
        }
        if (!tenantId.equals(role.getTenantId())) {
            throw new DataValidationException("Role tenant does not match the current tenant!");
        }
        validateString("Role name", role.getName());
        role.setName(role.getName().trim());
        if (role.getDescription() != null) {
            role.setDescription(role.getDescription().trim());
        }
        if (role.getName().isEmpty()) {
            throw new DataValidationException("Role name should be specified!");
        }
        if (role.getName().length() > 255) {
            throw new DataValidationException("Role name is too long!");
        }
        if (role.getDescription() != null && role.getDescription().length() > 255) {
            throw new DataValidationException("Role description is too long!");
        }
    }

    @Override
    protected void validateCreate(TenantId tenantId, Role role) {
        if (roleDao.findByTenantIdAndNameIgnoreCase(tenantId, role.getName()) != null) {
            throw new DataValidationException("Role with such name already exists!");
        }
    }

    @Override
    protected Role validateUpdate(TenantId tenantId, Role role) {
        Role existing = roleDao.findById(tenantId, role.getId());
        if (existing == null) {
            throw new DataValidationException("Can't update non existing role!");
        }
        if (!existing.getName().equals(role.getName())
                && roleDao.findByTenantIdAndNameIgnoreCase(tenantId, role.getName()) != null) {
            throw new DataValidationException("Role with such name already exists!");
        }
        return existing;
    }

}
