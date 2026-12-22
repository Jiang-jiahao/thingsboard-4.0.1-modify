import { Component, Inject } from '@angular/core';
import { MAT_DIALOG_DATA, MatDialogRef } from '@angular/material/dialog';
import { FormBuilder, FormGroup, Validators } from '@angular/forms';
import {
  Role,
  RoleAction,
  RoleModule,
  RoleModuleNode,
  RolePermissions,
  roleActions,
  roleModuleTree
} from '@shared/models/role.model';

interface LeafState {
  read: boolean;
  create: boolean;
  write: boolean;
  delete: boolean;
}

interface TreeRow {
  key: string;
  labelKey: string;
  indent: number;
  module?: RoleModule;
  leafModules?: RoleModule[];
  expanded?: boolean;
}

@Component({
  selector: 'jnks-iot-role-dialog',
  templateUrl: './role-dialog.component.html',
  styleUrls: []
})
export class RoleDialogComponent {

  form: FormGroup;
  rows: TreeRow[] = [];
  readonly roleActions = roleActions;
  state: {[module: string]: LeafState} = {};

  constructor(private fb: FormBuilder,
              private dialogRef: MatDialogRef<RoleDialogComponent>,
              @Inject(MAT_DIALOG_DATA) private data: {role?: Role}) {
    const role = data?.role;
    this.form = this.fb.group({
      name: [role ? role.name : '', [Validators.required, Validators.maxLength(255)]],
      description: [role && role.description ? role.description : '', [Validators.maxLength(255)]]
    });
    this.initState(role);
    this.rows = this.flatten(roleModuleTree, 0);
  }

  get isNew(): boolean {
    return !this.data?.role;
  }

  private initState(role: Role): void {
    const permissions = role && role.permissions ? role.permissions : {};
    roleModuleTree.forEach((node) => {
      this.collectModules(node).forEach((module) => {
        const actions: RoleAction[] = permissions[module] || [];
        this.state[module] = {
          read: actions.includes(RoleAction.READ),
          create: actions.includes(RoleAction.CREATE),
          write: actions.includes(RoleAction.WRITE),
          delete: actions.includes(RoleAction.DELETE)
        };
      });
    });
  }

  private collectModules(node: RoleModuleNode): RoleModule[] {
    if (node.module) {
      return [node.module];
    }
    return (node.children || []).reduce((acc, child) => acc.concat(this.collectModules(child)), [] as RoleModule[]);
  }

  private flatten(nodes: RoleModuleNode[], indent: number): TreeRow[] {
    const result: TreeRow[] = [];
    nodes.forEach((node) => {
      const row: TreeRow = {
        key: node.key,
        labelKey: 'role.module.' + node.key,
        indent,
        module: node.module
      };
      if (node.children) {
        row.leafModules = this.collectModules(node);
      }
      result.push(row);
      if (node.children) {
        result.push(...this.flatten(node.children, indent + 1));
      }
    });
    return result;
  }

  isGroup(row: TreeRow): boolean {
    return !!row.leafModules;
  }

  groupChecked(row: TreeRow, action: RoleAction): boolean {
    return (row.leafModules || []).every((module) => this.isChecked(module, action));
  }

  groupIndeterminate(row: TreeRow, action: RoleAction): boolean {
    const some = (row.leafModules || []).some((module) => this.isChecked(module, action));
    return some && !this.groupChecked(row, action);
  }

  toggleGroup(row: TreeRow, action: RoleAction): void {
    const value = !this.groupChecked(row, action);
    (row.leafModules || []).forEach((module) => this.setAction(module, action, value));
  }

  toggleRow(row: TreeRow): void {
    if (!row.module) {
      return;
    }
    const value = !roleActions.every((action) => this.isChecked(row.module, action));
    roleActions.forEach((action) => this.setAction(row.module, action, value));
  }

  isChecked(module: RoleModule | undefined, action: RoleAction): boolean {
    if (!module) {
      return false;
    }
    const leaf = this.state[module];
    if (!leaf) {
      return false;
    }
    switch (action) {
      case RoleAction.READ:
        return leaf.read;
      case RoleAction.CREATE:
        return leaf.create;
      case RoleAction.WRITE:
        return leaf.write;
      case RoleAction.DELETE:
        return leaf.delete;
      default:
        return false;
    }
  }

  setAction(module: RoleModule | undefined, action: RoleAction, value: boolean): void {
    if (!module) {
      return;
    }
    const leaf = this.state[module];
    if (!leaf) {
      return;
    }
    switch (action) {
      case RoleAction.READ:
        leaf.read = value;
        break;
      case RoleAction.CREATE:
        leaf.create = value;
        break;
      case RoleAction.WRITE:
        leaf.write = value;
        break;
      case RoleAction.DELETE:
        leaf.delete = value;
        break;
    }
  }

  save(): void {
    if (this.form.invalid) {
      this.form.markAllAsTouched();
      return;
    }
    const permissions: RolePermissions = {};
    Object.keys(this.state).forEach((module) => {
      const leaf = this.state[module];
      const actions: RoleAction[] = [];
      if (leaf.read) {
        actions.push(RoleAction.READ);
      }
      if (leaf.create) {
        actions.push(RoleAction.CREATE);
      }
      if (leaf.write) {
        actions.push(RoleAction.WRITE);
      }
      if (leaf.delete) {
        actions.push(RoleAction.DELETE);
      }
      permissions[module] = actions;
    });
    const role: Role = {
      name: this.form.value.name,
      description: this.form.value.description,
      permissions
    };
    if (this.data?.role) {
      role.id = this.data.role.id;
      role.version = this.data.role.version;
    }
    this.dialogRef.close(role);
  }

  cancel(): void {
    this.dialogRef.close(null);
  }

}
