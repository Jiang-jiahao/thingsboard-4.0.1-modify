import { NgModule } from '@angular/core';
import { CommonModule } from '@angular/common';
import { SharedModule } from '@shared/shared.module';
import { RoleRoutingModule } from '@home/pages/role/role-routing.module';
import { RoleDialogComponent } from '@home/pages/role/role-dialog.component';

@NgModule({
  declarations: [
    RoleDialogComponent
  ],
  imports: [
    CommonModule,
    SharedModule,
    RoleRoutingModule
  ]
})
export class RoleModule { }
