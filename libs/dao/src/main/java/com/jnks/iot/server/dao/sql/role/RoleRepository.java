package com.jnks.iot.server.dao.sql.role;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import com.jnks.iot.server.dao.model.sql.RoleEntity;

import java.util.List;
import java.util.UUID;

public interface RoleRepository extends JpaRepository<RoleEntity, UUID> {

    List<RoleEntity> findAllByTenantId(UUID tenantId);

    Page<RoleEntity> findAllByTenantId(UUID tenantId, Pageable pageable);

    RoleEntity findByTenantIdAndName(UUID tenantId, String name);

    RoleEntity findByTenantIdAndNameIgnoreCase(UUID tenantId, String name);

    Long countByTenantId(UUID tenantId);

}
