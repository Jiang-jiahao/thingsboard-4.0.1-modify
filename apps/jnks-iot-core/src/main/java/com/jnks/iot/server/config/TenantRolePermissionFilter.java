package com.jnks.iot.server.config;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpMethod;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import com.jnks.iot.server.common.data.role.Role;
import com.jnks.iot.server.common.data.role.RoleAction;
import com.jnks.iot.server.common.data.role.RoleModule;
import com.jnks.iot.server.service.security.model.SecurityUser;
import com.jnks.iot.server.service.security.permission.RoleModuleMapping;
import com.jnks.iot.server.service.security.permission.RolePermissionResolver;

import java.io.IOException;
import java.util.List;

/**
 * 角色兜底过滤器：按 URL 前缀 → 模块、HTTP 方法 → 操作做粗粒度拦截。
 * 精确的新增/修改区分由 DefaultAccessControlService 完成，这里只保证"只读角色一定写不进去"。
 */
@Slf4j
@Component
public class TenantRolePermissionFilter extends OncePerRequestFilter {

    private static final List<String> WHITELIST_PREFIXES = List.of(
            "/api/auth/", "/api/noauth/", "/api/user/settings", "/api/v1/", "/api/ws/");

    // 语义上是"读"的 POST 接口（查询编排），不能按写请求拦截
    private static final List<String> READ_ONLY_POST_PREFIXES = List.of(
            "/api/entitiesQuery/", "/api/alarmsQuery/");

    private final RolePermissionResolver rolePermissionResolver;

    public TenantRolePermissionFilter(RolePermissionResolver rolePermissionResolver) {
        this.rolePermissionResolver = rolePermissionResolver;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
            throws ServletException, IOException {
        if (!requiresCheck(request)) {
            filterChain.doFilter(request, response);
            return;
        }
        SecurityUser user = currentUser();
        if (user == null) {
            filterChain.doFilter(request, response);
            return;
        }
        if (!rolePermissionResolver.hasAssignedRole(user)) {
            filterChain.doFilter(request, response);
            return;
        }
        Role role = rolePermissionResolver.findRole(user);
        String method = request.getMethod();
        String uri = request.getRequestURI();
        if (HttpMethod.POST.matches(method) && READ_ONLY_POST_PREFIXES.stream().anyMatch(uri::startsWith)) {
            filterChain.doFilter(request, response);
            return;
        }
        if (!isWriteMethod(method)) {
            // 读请求不做 API 级拦截：模块可见性由前端菜单/路由控制，避免首页轮询等壳层接口被误伤
            filterChain.doFilter(request, response);
            return;
        }
        RoleModule module = RoleModuleMapping.moduleOfUri(uri);
        if (role == null || module == null) {
            if (role == null) {
                log.warn("Role-restricted user [{}] has dangling roleId, denying write [{} {}]", user.getId(), method, uri);
            } else {
                log.warn("Role-restricted user [{}] attempted write to unmapped URL [{} {}], denied",
                        user.getId(), method, uri);
            }
            response.sendError(HttpServletResponse.SC_FORBIDDEN, "You don't have permission to perform this operation!");
            return;
        }
        boolean allowed;
        if (HttpMethod.DELETE.matches(method)) {
            allowed = role.isAllowed(module, RoleAction.DELETE);
        } else {
            // 方法层面分不清新增/修改，任一放行；精确判定交给 AccessControlService
            allowed = role.isAllowed(module, RoleAction.CREATE) || role.isAllowed(module, RoleAction.WRITE);
        }
        if (!allowed) {
            log.debug("Role [{}] denies [{} {}] on module [{}]", role.getId(), method, uri, module);
            response.sendError(HttpServletResponse.SC_FORBIDDEN, "You don't have permission to perform this operation!");
            return;
        }
        filterChain.doFilter(request, response);
    }

    private boolean requiresCheck(HttpServletRequest request) {
        String uri = request.getRequestURI();
        if (!uri.startsWith("/api/")) {
            return false;
        }
        for (String prefix : WHITELIST_PREFIXES) {
            if (uri.startsWith(prefix)) {
                return false;
            }
        }
        return true;
    }

    private boolean isWriteMethod(String method) {
        return !HttpMethod.GET.matches(method) && !HttpMethod.HEAD.matches(method) && !HttpMethod.OPTIONS.matches(method);
    }

    private SecurityUser currentUser() {
        Authentication authentication = SecurityContextHolder.getContext().getAuthentication();
        if (authentication != null && authentication.getPrincipal() instanceof SecurityUser user) {
            return user;
        }
        return null;
    }

}
