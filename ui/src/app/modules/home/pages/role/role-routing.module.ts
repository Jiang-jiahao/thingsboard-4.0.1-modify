import { NgModule } from '@angular/core';
import { RouterModule, Routes } from '@angular/router';

// 角色管理挂在「设置」页的标签下发（/settings/roles），旧地址重定向过去
const routes: Routes = [
  {
    path: 'roles',
    redirectTo: '/settings/roles',
    pathMatch: 'full'
  }
];

@NgModule({
  imports: [RouterModule.forChild(routes)],
  exports: [RouterModule]
})
export class RoleRoutingModule { }
