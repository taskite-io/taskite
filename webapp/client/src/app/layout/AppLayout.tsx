/*
 * Copyright (c) 2026 lzgabel and Taskite contributors
 *
 * Licensed under the Taskite Community License, Version 1.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at:
 *
 *     https://github.com/taskite-io/taskite/blob/main/LICENSE
 *
 * The Software is source-available for non-commercial use and limited evaluation
 * use. Other commercial use requires a separate written license. The Software is
 * provided "AS IS", without warranties or conditions of any kind.
 */
/**
 * 应用布局组件
 * 左侧导航 + 顶部面包屑与主题切换 + 内容区
 * 品牌：Taskite Console – 分布式分布式任务控制台
 */

import React, { useState, useEffect } from 'react';
import { Layout, Menu, Tooltip, Tag } from 'antd';
import { useLocation, useNavigate } from 'react-router-dom';
import {
  LayoutGrid,
  ArrowUpRight,
  BookOpen,
  Network,
  Boxes,
  Cpu,
  FileCode2,
  Layers3,
  ListChecks,
  RotateCcw,
  ChevronLeft,
  ChevronRight,
  Moon,
  Sun,
  Activity,
} from 'lucide-react';
import { cn } from '@/shared/lib/utils';
import { TaskiteIcon } from '@/shared/ui/TaskiteIcon';
import { useConsoleTheme } from '@/shared/ui/ConsoleTheme';
import {useBootstrap} from '@/shared/ui/ConsoleBootstrap';

const { Header, Sider, Content } = Layout;

const menuGroups = [
  { key: 'workspace', label: '工作空间', items: [
    { key: '/', icon: <LayoutGrid size={18} />, label: '运行总览' },
  ] },
  { key: 'infrastructure', label: '基础设施', items: [
    { key: '/pd', icon: <Network size={18} />, label: 'PD 管理' },
    { key: '/clusters', icon: <Boxes size={18} />, label: 'Broker 集群' },
  ] },
  { key: 'execution', label: '业务执行', items: [
    { key: '/workers', icon: <Cpu size={18} />, label: 'Worker 注册' },
    { key: '/workers/yields', icon: <RotateCcw size={18} />, label: '任务释放' },
  ] },
  { key: 'resources', label: '资源管理', items: [
    { key: '/subscriptions/distributions', icon: <FileCode2 size={18} />, label: '任务订阅' },
    { key: '/subscriptions/mirrors', icon: <Layers3 size={18} />, label: 'Mirror 关系' },
  ] },
  { key: 'operations', label: '运维管理', items: [
    { key: '/changes', icon: <ListChecks size={18} />, label: '变更追踪' },
  ] },
];

const ENV_INFO = {
  productName: 'Taskite Console',
};

export const AppLayout: React.FC<{ children: React.ReactNode }> = ({ children }) => {
  const location = useLocation();
  const navigate = useNavigate();
  const [collapsed, setCollapsed] = useState(false);
  const { dark: darkMode, toggle: toggleTheme } = useConsoleTheme();
  const bootstrap = useBootstrap();
  const grafana = import.meta.env.VITE_TASKITE_CONSOLE_GRAFANA_URL;

  const selected = menuGroups.flatMap(group => group.items).reduce<(typeof menuGroups)[number]['items'][number] | undefined>(
    (match, item) => {
      const matches = location.pathname === item.key || (item.key !== '/' && location.pathname.startsWith(`${item.key}/`));
      return matches && (!match || item.key.length > match.key.length) ? item : match;
    }, undefined);
  useEffect(() => {
    window.scrollTo(0, 0);
  }, [location.pathname]);

  const breadcrumbs = selected ? [selected.label, ...(selected.key !== location.pathname ? ['详情'] : [])] : [];

  return (
    <Layout className="min-h-screen">
      {/* 侧边导航 */}
      <Sider
        trigger={null}
        collapsible
        collapsed={collapsed}
        width={232}
        collapsedWidth={64}
        breakpoint="md"
        onBreakpoint={setCollapsed}
        className="console-sidebar z-50 border-r border-[hsl(var(--border))]"
        style={{ background: 'hsl(var(--card))' }}
      >
        {/* Logo 区域 */}
        <div
          className={cn(
            'h-14 flex items-center px-3 border-b border-[hsl(var(--border))]',
            collapsed && 'justify-center px-2'
          )}
        >
          <div className="flex items-center justify-center flex-shrink-0">
            <TaskiteIcon size={collapsed ? 28 : 28} />
          </div>
          {!collapsed && (
            <div className="ml-3 overflow-hidden">
              <div className="font-semibold text-[hsl(var(--foreground))] text-sm leading-tight">
                Taskite Console
              </div>
              <div className="text-[10px] text-[hsl(var(--muted-foreground))] leading-tight truncate">
                分布式任务控制台
              </div>
            </div>
          )}
        </div>

        {/* 导航菜单 */}
        <nav className="console-navigation" aria-label="主导航">
          {!collapsed && <div className="console-deployment" title={bootstrap.deploymentId}>
            <span className="console-deployment-icon"><Network size={16} /></span>
            <div><strong>集群控制台</strong><small><i aria-hidden="true" />{bootstrap.nodeId} · PD 接入节点</small></div>
          </div>}
          <Menu
            mode="inline"
            inlineIndent={14}
            selectedKeys={selected ? [selected.key] : []}
            onClick={({ key }) => navigate(key)}
            items={menuGroups.map(group => ({
              key: group.key,
              type: 'group',
              label: collapsed ? undefined : group.label,
              children: group.items.map(item => ({
                ...item,
                'aria-current': selected?.key === item.key ? 'page' : undefined,
              })),
              className: 'console-menu-group',
            }))}
          />
        </nav>

        {/* 底部折叠按钮 */}
        <div className="p-3 border-t border-[hsl(var(--border))]">
          {!collapsed && <>
            <a className="console-sidebar-docs" href="https://github.com/taskite-io/taskite" target="_blank" rel="noreferrer">
              <strong><BookOpen size={15} />让每一个任务可靠执行</strong>
              <span>开发者指南<ArrowUpRight size={13} /></span>
            </a>
            <div className="console-sidebar-build" title={`部署 ${bootstrap.deploymentId} · 节点 ${bootstrap.nodeId}`}>
              <span aria-hidden="true" />{bootstrap.buildVersion}
            </div>
          </>}
          <button
            onClick={() => setCollapsed(!collapsed)}
            aria-label={collapsed ? '展开导航' : '收起导航'}
            className="w-full flex items-center justify-center p-2 rounded-lg hover:bg-[hsl(var(--muted))] transition-colors text-[hsl(var(--muted-foreground))]"
          >
            {collapsed ? <ChevronRight size={16} /> : <ChevronLeft size={16} />}
            {!collapsed && <span className="ml-2">收起导航</span>}
          </button>
        </div>
      </Sider>

      {/* 右侧主体 */}
      <Layout
        className="transition-all duration-300"
        style={{ minWidth: 0 }}
      >
        {/* 顶部导航栏 */}
        <Header
          className="console-topbar flex items-center justify-between px-6 h-14 sticky top-0 z-40 border-b border-[hsl(var(--border))]"
          style={{ background: 'hsl(var(--card))' }}
        >
          {/* 左侧面包屑 */}
          <div className="flex items-center gap-2 min-w-0">
            <Activity size={14} className="text-[hsl(var(--primary))] flex-shrink-0" />
            {breadcrumbs.length > 0 ? (
              <div className="flex items-center gap-1.5 text-sm min-w-0">
                <span className="text-[hsl(var(--muted-foreground))] truncate">
                  {ENV_INFO.productName}
                </span>
                {breadcrumbs.map((part, i) => (
                  <React.Fragment key={i}>
                    <span className="text-[hsl(var(--border))]">/</span>
                    <span
                      className={cn(
                        'truncate',
                        i === breadcrumbs.length - 1
                          ? 'text-[hsl(var(--foreground))] font-medium'
                          : 'text-[hsl(var(--muted-foreground))]'
                      )}
                    >
                      {part}
                    </span>
                  </React.Fragment>
                ))}
              </div>
            ) : (
              <span className="text-sm text-[hsl(var(--foreground))] font-medium">
                {ENV_INFO.productName}
              </span>
            )}
          </div>

          {/* 主题切换 */}
          <div className="flex items-center flex-shrink-0">
            {collapsed && <Tooltip title={`部署 ${bootstrap.deploymentId} · 节点 ${bootstrap.nodeId}`}>
              <Tag>{bootstrap.buildVersion}</Tag>
            </Tooltip>}
            <a href="/console/licenses.txt" className="mr-3" target="_blank" rel="noreferrer">许可</a>
            {typeof grafana === 'string' && /^https?:\/\//.test(grafana) && <a className="mr-3" href={grafana} target="_blank" rel="noreferrer">Grafana</a>}
            <Tooltip title={darkMode ? '切换亮色主题' : '切换暗色主题'}>
              <button
                onClick={toggleTheme}
                aria-label={darkMode ? '切换亮色主题' : '切换暗色主题'}
                className="flex items-center justify-center w-8 h-8 rounded-lg hover:bg-[hsl(var(--muted))] transition-colors text-[hsl(var(--muted-foreground))] hover:text-[hsl(var(--foreground))]"
              >
                {darkMode ? <Sun size={16} /> : <Moon size={16} />}
              </button>
            </Tooltip>
          </div>
        </Header>

        {/* 内容区域 */}
        <Content className="console-content bg-[hsl(var(--background))] min-h-[calc(100vh-56px)]">
          {children}
        </Content>
      </Layout>
    </Layout>
  );
};
