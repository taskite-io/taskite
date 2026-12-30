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
 * Worker 查看页面
 * 完整注册列表 + 全字段表格 + Drawer 详情
 */

import {WorkerStatus} from '@/shared/api/enums';
import React, { useCallback, useState } from 'react';
import { Alert, Card, Table, Tag, Tooltip, Button, Drawer, Empty, Descriptions, Progress, Tabs } from 'antd';
import {Link, useNavigate, useSearchParams} from 'react-router-dom';
import { ArrowUpRight, Cpu } from 'lucide-react';
import { StatusTag } from '@/shared/ui/StatusTag';
import { CopyableId } from '@/shared/ui/CopyableId';
import { PageHeader, DrawerTitle, MetricStrip } from '@/shared/ui/DetailPrimitives';
import { formatDateTime, formatDateTimeRelative, encodeWorkerKey } from '@/shared/lib/format';
import {apiClient} from '@/shared/api/client';
import {usePolling} from '@/shared/hooks/usePolling';
import {RequestState} from '@/shared/ui/RequestState';
import type { WorkerListResponse, WorkerRegistration } from '@/shared/api/types';
import {Capacity, ContextBanner, SnapshotNote} from '@/shared/ui/InteractionPrimitives';
import {columnFilterTitles} from '@/shared/ui/ColumnFilters';

const JobTypeText: React.FC<{value: string; detail?: boolean}> = ({value, detail = false}) => (
  <Tooltip title={value} trigger={['hover', 'focus']} overlayClassName="worker-job-type-tooltip">
    <span tabIndex={0} className={`worker-job-type-text${detail ? ' worker-job-type-detail' : ''}`}>{value}</span>
  </Tooltip>
);

export const WorkerListPage: React.FC = () => {
  const navigate = useNavigate();
  const [params, setParams] = useSearchParams();
  const [pagination, setPagination] = useState({current: 1, pageSize: 20});
  const cluster = params.get('cluster') || '';
  const tenant = params.get('tenant') || '';
  const name = params.get('name') || '';
  const state = usePolling(useCallback((signal: AbortSignal) => {
    const query = new URLSearchParams();
    if (cluster) query.set('cluster', cluster);
    if (tenant) query.set('tenant', tenant);
    if (name) query.set('name', name);
    return apiClient.get<WorkerListResponse>(`/workers${query.size ? `?${query}` : ''}`, signal);
  }, [cluster, tenant, name]), {interval: 5000, enabled: true, cacheKey: JSON.stringify(['workers', cluster, tenant, name])});
  const workers = state.data;
  const requestedStatus = params.get('status');
  const status = requestedStatus === WorkerStatus.ONLINE || requestedStatus === WorkerStatus.OFFLINE ? requestedStatus : 'all';
  const visibleWorkers = (workers?.workers ?? []).filter(w => status === 'all' || w.status === status);
  const yieldPath = (worker?: WorkerRegistration) => `/workers/yields?${new URLSearchParams({
    ...(worker ? {cluster: worker.clusterId, tenant: worker.tenantId, workerId: worker.workerId, workerLeaseToken: worker.workerLeaseToken}
      : {...(cluster ? {cluster} : {}), ...(tenant ? {tenant} : {})}),
    returnTo: `/workers${params.size ? `?${params}` : ''}`,
  })}`;
  const filterTitle = columnFilterTitles(params, next => {
    setPagination(p => ({...p, current: 1}));
    setParams(next);
  });
  const workerKey = params.get('worker');
  const selectedWorker = workers?.workers.find(w => encodeWorkerKey(w.clusterId, w.tenantId, w.name, w.workerId) === workerKey) ?? null;
  const setSelectedWorker = (worker: WorkerRegistration | null) => {
    const next = new URLSearchParams(params);
    if (worker) next.set('worker', encodeWorkerKey(worker.clusterId, worker.tenantId, worker.name, worker.workerId));
    else next.delete('worker');
    setParams(next);
  };

  return (
    <div className="space-y-6">
      {/* 页头 + 统计 */}
      <PageHeader title="Worker 注册" icon={<Cpu size={21} />}
        subtitle="从注册身份到租约快照，定位业务执行节点的运行状态。"
        actions={<><Button onClick={() => navigate(yieldPath())}>任务释放记录 <ArrowUpRight size={14}/></Button><Button aria-label="刷新" onClick={state.refresh}>刷新</Button></>} />
      <RequestState state={{...state, loading: false}} />
      {!!workers?.offline && <ContextBanner tone="warning" title={`${workers.offline} 个 Worker 离线，任务恢复进度需要进一步确认`}
        description="离线不等于任务已释放。查看对应会话的释放记录，确认每个分区是否已将任务恢复为可领取状态。"
        action={<Button size="small" onClick={() => navigate(yieldPath())}>查看释放进度 <ArrowUpRight size={13}/></Button>}/>}
      {workerKey && workers && !selectedWorker && <Alert type="info" message="该注册记录已不在当前查询结果中" />}
      <MetricStrip separated items={[
        { label: '注册总数', value: workers?.total ?? '—', tone: 'brand' },
        { label: '在线 Worker', value: workers?.online ?? '—', tone: 'success' },
        { label: '离线 Worker', value: workers?.offline ?? '—', tone: 'warning' },
        { label: '所属集群', value: workers ? new Set(workers.workers.map((worker) => worker.clusterId)).size : '—' },
      ]} />

      {/* Worker 表格 */}
      <Card className="shadow-sm">
          <Table
            dataSource={visibleWorkers}
            loading={state.loading}
            locale={{emptyText: <Empty description={cluster || tenant || name || status !== 'all' ? '暂无符合筛选条件的 Worker，可在表头重置筛选' : '暂无 Worker 注册记录'} image={Empty.PRESENTED_IMAGE_SIMPLE} />}}
            rowKey={(r) => encodeWorkerKey(r.clusterId, r.tenantId, r.name, r.workerId)}
            size="small"
            tableLayout="fixed"
            pagination={{...pagination, onChange: (current, pageSize) => setPagination({current, pageSize}), showSizeChanger: true, showTotal: (t) => `共 ${t} 条`}}
            scroll={{ x: 940 }}
            onRow={(record) => ({
              onClick: () => setSelectedWorker(record),
              className: 'cursor-pointer',
            })}
            columns={[
              {title:filterTitle('Worker / 注册标识', [{key:'name',label:'Worker 名称',placeholder:'输入名称精确查询'}]),key:'worker',width:210,render:(_,w:WorkerRegistration)=><div className="wk-entity-cell"><span className={`wk-row-icon ${w.status==='OFFLINE'?'muted':''}`}><Cpu size={18}/></span><div><Button type="link" className="p-0" onClick={e=>{e.stopPropagation();setSelectedWorker(w);}}>{w.name}</Button><div className="wk-secondary"><CopyableId id={w.workerId} maxLength={26}/></div></div></div>},
              {title:filterTitle('集群 / 租户', [{key:'cluster',label:'所属集群',placeholder:'输入集群精确查询'},{key:'tenant',label:'所属租户',placeholder:'输入租户精确查询'}]),key:'scope',width:115,render:(_,w:WorkerRegistration)=><div className="wk-two-lines"><span>{w.clusterId}</span><small>{w.tenantId}</small></div>},
              {title:'任务类型',dataIndex:'jobType',width:140,render:(v:string)=><JobTypeText value={v}/>},
              {title:filterTitle('状态', [{key:'status',label:'注册状态',type:'single',allLabel:'全部注册',total:workers?.total,options:[
                {value:WorkerStatus.ONLINE,label:'在线',count:workers?.online},{value:WorkerStatus.OFFLINE,label:'离线',count:workers?.offline},
              ]}]),dataIndex:'status',width:88,render:(v:string)=><StatusTag status={v} category="worker"/>},
              {title:'活动 / 容量',key:'jobs',width:100,render:(_,w:WorkerRegistration)=><Capacity active={w.activeJobs} total={w.maxJobsActive}/>},
              {title:'并发',dataIndex:'concurrency',width:52},
              {title:'最后续约',dataIndex:'lastRenewal',width:105,render:(v:string)=>formatDateTimeRelative(v)},
              {title:'操作',key:'actions',width:115,fixed:'right',render:(_,w:WorkerRegistration)=>w.status===WorkerStatus.OFFLINE?
                <Button type="link" className="p-0" onClick={e=>{e.stopPropagation();navigate(yieldPath(w));}}>查看释放 <ArrowUpRight size={13}/></Button>:
                <Button type="link" className="p-0" onClick={e=>{e.stopPropagation();setSelectedWorker(w);}}>注册详情</Button>},
            ]}
          />
      </Card>

      <SnapshotNote updated={state.lastUpdated}>活动任务与消费配置来自最后一次心跳；本页仅查看，不提供启停或重试。</SnapshotNote>
      {/* Worker Drawer */}
      <Drawer
        rootClassName="console-drawer console-detail-drawer"
        aria-label="Worker 注册详情"
        open={!!selectedWorker}
        onClose={() => setSelectedWorker(null)}
        title={<DrawerTitle title={selectedWorker?.name} eyebrow="WORKER / 注册详情" icon={<Cpu size={22} />} />}
        width="min(640px, 100vw)"
        footer="注册信息与消费配置来自最近一次上报"
      >
        {selectedWorker && (
          <div className="drawer-detail-layout">
            {selectedWorker.status === WorkerStatus.OFFLINE && (
              <Alert
                message="离线，数值来自最后一次上报的快照"
                type="warning"
                showIcon
              />
            )}
            <div className="object-summary">
              <CopyableId id={selectedWorker.workerId} maxLength={36} />
              <StatusTag status={selectedWorker.status} category="worker" />
            </div>
            <MetricStrip items={[
              { label: '活动任务', value: selectedWorker.activeJobs, tone: 'brand' },
              { label: '任务容量', value: selectedWorker.maxJobsActive },
              { label: '并发数', value: selectedWorker.concurrency },
            ]} />
            <Tabs
              key={workerKey ?? undefined}
              className="drawer-detail-tabs"
              defaultActiveKey="registration"
              destroyInactiveTabPane
              items={[
                {
                  key: 'registration', label: '注册信息', children: <>
                    <p className="drawer-detail-note">Worker 的身份、所属集群与任务类型</p>
                    <Descriptions size="small" column={1} className="worker-detail-fields worker-registration-details">
                      <Descriptions.Item label="名称">{selectedWorker.name}</Descriptions.Item>
                      <Descriptions.Item label="Worker ID">
                        <CopyableId id={selectedWorker.workerId} maxLength={30} />
                      </Descriptions.Item>
                      <Descriptions.Item label="Worker Lease Token">
                        <CopyableId id={selectedWorker.workerLeaseToken} maxLength={24} />
                      </Descriptions.Item>
                      {selectedWorker.status === WorkerStatus.OFFLINE && (
                        <Descriptions.Item label="任务释放">
                          <Link className="worker-yield-link" to={yieldPath(selectedWorker)}>
                            <span>查看释放记录</span><ArrowUpRight size={13} aria-hidden="true" />
                          </Link>
                        </Descriptions.Item>
                      )}
                      <Descriptions.Item label="所属集群">{selectedWorker.clusterId}</Descriptions.Item>
                      <Descriptions.Item label="租户">{selectedWorker.tenantId}</Descriptions.Item>
                      <Descriptions.Item label="Job Type">
                        <JobTypeText value={selectedWorker.jobType} detail />
                      </Descriptions.Item>
                      <Descriptions.Item label="Client Version">
                        <Tag className="rounded-full text-xs">{selectedWorker.clientVersion}</Tag>
                      </Descriptions.Item>
                    </Descriptions>
                  </>,
                },
                {
                  key: 'lease', label: '时间与续约', children:
                    <Descriptions size="small" column={1} className="worker-detail-fields">
                      <Descriptions.Item label="注册时间">{formatDateTime(selectedWorker.registeredAt)}</Descriptions.Item>
                      <Descriptions.Item label="最后续约">{formatDateTime(selectedWorker.lastRenewal)}</Descriptions.Item>
                      <Descriptions.Item label="租约到期">{Number(selectedWorker.leaseDeadlineEpochMillis) > 0 ? formatDateTime(new Date(Number(selectedWorker.leaseDeadlineEpochMillis)).toISOString()) : '—'}</Descriptions.Item>
                      <Descriptions.Item label="状态变更时间">{formatDateTime(selectedWorker.statusChangedAt)}</Descriptions.Item>
                      <Descriptions.Item label="续约超时">{selectedWorker.renewalTimeoutMillis.toLocaleString()} ms</Descriptions.Item>
                    </Descriptions>,
                },
                {
                  key: 'consumption', label: '消费配置', children: <>
                    <div className="worker-consumption-usage">
                      <div className="metric-label">容量使用率</div>
                      <Progress percent={selectedWorker.maxJobsActive ? Math.round(selectedWorker.activeJobs / selectedWorker.maxJobsActive * 100) : 0} size="small" />
                    </div>
                    <Descriptions size="small" column={1} className="worker-detail-fields">
                      <Descriptions.Item label="任务超时">{selectedWorker.timeoutMillis.toLocaleString()} ms</Descriptions.Item>
                      <Descriptions.Item label="请求超时">{selectedWorker.requestTimeoutMillis.toLocaleString()} ms</Descriptions.Item>
                      <Descriptions.Item label="轮询间隔">{selectedWorker.pollIntervalMillis.toLocaleString()} ms</Descriptions.Item>
                    </Descriptions>
                  </>,
                },
                {
                  key: 'variables', label: '拉取变量', children: <>
                    <p className="drawer-detail-note">任务激活时需要读取的变量</p>
                    {selectedWorker.fetchVariables.length > 0
                      ? <div className="worker-fetch-variables">{selectedWorker.fetchVariables.map((v) => (
                        <Tag key={v} className="rounded-full text-xs" color="blue">{v}</Tag>
                      ))}</div>
                      : <p className="worker-variables-empty">未指定变量</p>}
                  </>,
                },
              ]}
            />
          </div>
        )}
      </Drawer>
    </div>
  );
};
