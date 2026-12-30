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
import React from 'react';
import { Descriptions, Drawer, Empty, Table, Tabs, Tag } from 'antd';
import { AlertCircle, Boxes, CheckCircle2 } from 'lucide-react';
import { MemberRole } from '@/shared/api/enums';
import type { BrokerInfo, BrokerPartitionReport } from '@/shared/api/types';
import { formatDateTime, formatDateTimeRelative, formatEndpoint } from '@/shared/lib/format';
import { CopyableId } from '@/shared/ui/CopyableId';
import { DrawerTitle, MetricStrip } from '@/shared/ui/DetailPrimitives';
import { NetworkEndpoint } from '@/shared/ui/NetworkEndpoint';
import { RaftRoleTag } from '@/shared/ui/RaftRoleTag';
import { StatusTag } from '@/shared/ui/StatusTag';

function PartitionReports({ partitions }: { partitions: BrokerPartitionReport[] }) {
  if (!partitions.length) {
    return <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="该节点暂无分区报告" />;
  }
  return (
    <Table<BrokerPartitionReport>
      dataSource={partitions}
      rowKey="partitionId"
      size="small"
      pagination={false}
      scroll={{ x: 600 }}
      columns={[
        { title: 'Partition', dataIndex: 'partitionId', key: 'partitionId', width: 76 },
        { title: 'Role', dataIndex: 'role', key: 'role', width: 92, render: (role: MemberRole) => <RaftRoleTag role={role} /> },
        {
          title: 'Lag', dataIndex: 'lag', key: 'lag', width: 64,
          render: (value: string) => (
            <span className={BigInt(value) > 0n ? 'text-[hsl(var(--warning))]' : 'text-[hsl(var(--success))]'}>{value}</span>
          ),
        },
        {
          title: 'Ready', dataIndex: 'readyForPromotion', key: 'readyForPromotion', width: 64,
          render: (ready: boolean) => ready
            ? <CheckCircle2 size={14} role="img" aria-label="可提升" className="text-[hsl(var(--success))]" />
            : <AlertCircle size={14} role="img" aria-label="不可提升" className="text-[hsl(var(--muted-foreground))]" />,
        },
        { title: 'Priority', dataIndex: 'priority', key: 'priority', width: 68 },
        { title: 'State', dataIndex: 'lifecycleState', key: 'lifecycleState', width: 105 },
        {
          title: 'Service Ready', key: 'serviceReady', width: 108,
          render: (_, report) => report.election?.serviceReady
            ? <Tag color="success" className="rounded-full text-xs">就绪</Tag>
            : <Tag className="rounded-full text-xs">未就绪</Tag>,
        },
      ]}
    />
  );
}

export function BrokerDetailDrawer({ broker, clusterId, onClose }: {
  broker: BrokerInfo | null;
  clusterId: string;
  onClose: () => void;
}) {
  return (
    <Drawer
      rootClassName="console-drawer console-detail-drawer"
      aria-label={broker ? `${broker.brokerId} 节点详情` : 'Broker 节点详情'}
      open={!!broker}
      onClose={onClose}
      title={<DrawerTitle title={broker?.brokerId} eyebrow="BROKER / 节点详情" icon={<Boxes size={22} />} />}
      width="min(720px, 100vw)"
      footer={`所属集群 · ${clusterId}`}
    >
      {broker && (
        <div className="drawer-detail-layout">
          <div className="object-summary broker-node-summary">
            <NetworkEndpoint value={formatEndpoint(broker.host, broker.port)} />
            <StatusTag status={broker.status} />
          </div>
          <MetricStrip items={[
            { label: '承载分区', value: broker.partitions.length, tone: 'brand' },
            { label: 'Leader 分区', value: broker.partitions.filter(p => p.role === MemberRole.LEADER).length, tone: 'warning' },
            { label: '服务就绪', value: broker.partitions.filter(p => p.election?.serviceReady).length, tone: 'success' },
          ]} />
          <Tabs
            key={broker.brokerId}
            className="drawer-detail-tabs"
            defaultActiveKey="information"
            destroyInactiveTabPane
            items={[
              {
                key: 'information', label: '节点信息', children: <>
                  <p className="drawer-detail-note">连接端点、版本与注册时间</p>
                  <Descriptions size="small" column={{ xs: 1, sm: 2, md: 2, lg: 2, xl: 2, xxl: 2 }}
                    layout="vertical" className="broker-node-fields">
                    <Descriptions.Item label="Broker ID"><CopyableId id={broker.brokerId} maxLength={30} /></Descriptions.Item>
                    <Descriptions.Item label="Version"><Tag className="rounded-full text-xs">{broker.version}</Tag></Descriptions.Item>
                    <Descriptions.Item label="Host">{broker.host}</Descriptions.Item>
                    <Descriptions.Item label="Port">{broker.port}</Descriptions.Item>
                    <Descriptions.Item label="Raft Port">{broker.raftPort}</Descriptions.Item>
                    <Descriptions.Item label="Registered">{formatDateTime(broker.registeredAt)}</Descriptions.Item>
                    <Descriptions.Item label="Last Renewal">{formatDateTimeRelative(broker.lastRenewal)}</Descriptions.Item>
                    <Descriptions.Item label="Renewal Timeout">{broker.renewalTimeoutMillis} ms</Descriptions.Item>
                  </Descriptions>
                </>,
              },
              {
                key: 'partition-reports', label: `分区报告 · ${broker.partitions.length}`, children: <>
                  <p className="drawer-detail-note">角色、复制延迟与服务就绪状态</p>
                  <PartitionReports partitions={broker.partitions} />
                </>,
              },
            ]}
          />
        </div>
      )}
    </Drawer>
  );
}
