import { Injectable } from '@angular/core';
import { DatePipe } from '@angular/common';
import { MatDialog } from '@angular/material/dialog';
import { TranslateService } from '@ngx-translate/core';
import { Observable, of } from 'rxjs';
import { filter, mergeMap } from 'rxjs/operators';
import {
  DateEntityTableColumn,
  EntityTableColumn,
  EntityTableConfig
} from '@home/models/entity/entities-table-config.models';
import { EntityType } from '@shared/models/entity-type.models';
import { Role } from '@shared/models/role.model';
import { RoleService } from '@core/http/role.service';
import { RoleDialogComponent } from '@home/pages/role/role-dialog.component';

@Injectable()
export class RolesTableConfigResolver {

  private readonly config: EntityTableConfig<Role> = new EntityTableConfig<Role>();

  constructor(private roleService: RoleService,
              private translate: TranslateService,
              private datePipe: DatePipe,
              private dialog: MatDialog) {
    this.config.entityType = EntityType.ROLE;
    this.config.entityTranslations = {
      type: 'role.roles',
      typePlural: 'role.roles',
      list: 'role.roles',
      nameStartsWith: 'role.name',
      details: 'role.roles',
      add: 'role.add-role',
      noEntities: 'role.no-roles',
      search: 'role.search',
      selectedEntities: 'role.selected-entities'
    };
    this.config.tableTitle = this.translate.instant('role.roles');
    this.config.columns.push(
      new DateEntityTableColumn<Role>('createdTime', 'common.created-time', this.datePipe, '170px'),
      new EntityTableColumn<Role>('name', 'role.name', '28%'),
      new EntityTableColumn<Role>('description', 'role.description', '35%'),
      new EntityTableColumn<Role>('permissions', 'role.modules-count', '17%',
        (role) => this.moduleCount(role).toString())
    );
    this.config.cellActionDescriptors.push({
      name: this.translate.instant('role.edit-role'),
      icon: 'edit',
      isEnabled: () => true,
      onAction: ($event, role) => this.editRole($event, role)
    });
    this.config.entitiesFetchFunction = pageLink => this.roleService.getRoles(pageLink);
    this.config.loadEntity = id => this.roleService.getRole(id.id);
    this.config.saveEntity = role => this.roleService.saveRole(role);
    this.config.deleteEntity = id => this.roleService.deleteRole(id.id);
    this.config.addEntity = () => this.addRole();
    this.config.deleteEntityTitle = role => this.translate.instant('role.delete-role-confirm', {name: role.name});
    this.config.deleteEntityContent = () => this.translate.instant('role.delete-role-content');
    this.config.deleteEntitiesTitle = count => this.translate.instant('role.delete-roles-title', {count});
    this.config.deleteEntitiesContent = () => this.translate.instant('role.delete-roles-content');
  }

  resolve(): Observable<EntityTableConfig<Role>> {
    return of(this.config);
  }

  private moduleCount(role: Role): number {
    if (!role.permissions) {
      return 0;
    }
    return Object.keys(role.permissions).filter((module) => role.permissions[module] && role.permissions[module].length > 0).length;
  }

  private addRole(): Observable<Role> {
    return this.dialog.open<RoleDialogComponent, {role?: Role}, Role>(RoleDialogComponent, {
      disableClose: true,
      width: '760px',
      data: {}
    }).afterClosed().pipe(
      filter((role) => !!role),
      mergeMap((role) => this.roleService.saveRole(role))
    );
  }

  private editRole($event: Event, role: Role): void {
    if ($event) {
      $event.stopPropagation();
    }
    this.dialog.open<RoleDialogComponent, {role?: Role}, Role>(RoleDialogComponent, {
      disableClose: true,
      width: '760px',
      data: {role}
    }).afterClosed().pipe(
      filter((updated) => !!updated),
      mergeMap((updated) => this.roleService.saveRole(updated))
    ).subscribe(() => this.config.updateData());
  }
}
