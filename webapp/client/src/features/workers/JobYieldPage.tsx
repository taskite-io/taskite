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
import React, {useCallback, useState} from 'react';
import {Alert, Button, Card, Descriptions, Empty, Progress, Table, Tag, Tooltip} from 'antd';
import {useNavigate, useParams, useSearchParams} from 'react-router-dom';
import {RotateCcw} from 'lucide-react';
import {JobYieldReason, JobYieldStatus} from '@/shared/api/enums';
import type {Int64String, JobYield, JobYieldResponse} from '@/shared/api/types';
import {apiClient} from '@/shared/api/client';
import {usePolling} from '@/shared/hooks/usePolling';
import {CopyableId} from '@/shared/ui/CopyableId';
import {PageHeader, DetailSection, MetricStrip} from '@/shared/ui/DetailPrimitives';
import {RequestState} from '@/shared/ui/RequestState';
import {formatDateTime} from '@/shared/lib/format';
import {Capacity, ContextBanner, ReturnContext, SnapshotNote} from '@/shared/ui/InteractionPrimitives';
import {columnFilterTitles} from '@/shared/ui/ColumnFilters';

const reasons: Record<JobYieldReason, string> = {
  [JobYieldReason.WORKER_LEASE_EXPIRED]: '租约到期',
  [JobYieldReason.WORKER_DEREGISTERED]: '主动注销',
  [JobYieldReason.WORKER_SESSION_REPLACED]: '会话替换',
};
const statuses: Record<JobYieldStatus, {color: string; label: string}> = {
  [JobYieldStatus.PENDING]: {color: 'processing', label: '等待释放'},
  [JobYieldStatus.COMPLETED]: {color: 'success', label: '已完成'},
  [JobYieldStatus.RETIRED]: {color: 'default', label: '分区已退役'},
};
const YieldStatus: React.FC<{status: JobYieldStatus}> = ({status}) => {
  const info = statuses[status];
  return <Tag color={info?.color ?? 'default'}>{info?.label ?? status}</Tag>;
};
const timestamp = (value: Int64String) => {
  const millis = Number(value);
  return millis > 0 && Number.isFinite(millis) && millis <= 8640000000000000
    ? formatDateTime(new Date(millis).toISOString()) : '—';
};
const text = (value: string) => <Tooltip title={value} trigger={['hover', 'focus']}><span tabIndex={0} className="block truncate">{value || '—'}</span></Tooltip>;
const filterKeys = ['cluster', 'tenant', 'workerId', 'workerLeaseToken'] as const;

export const JobYieldListPage: React.FC = () => {
  const navigate = useNavigate();
  const [params, setParams] = useSearchParams();
  const [pagination, setPagination] = useState({current: 1, pageSize: 20});
  const query = new URLSearchParams();
  filterKeys.forEach(key => {const value = params.get(key); if (value) query.set(key, value);});
  const queryString = query.toString();
  const selectedStatuses = params.getAll('status').filter(value =>
    value === JobYieldStatus.PENDING || value === JobYieldStatus.COMPLETED);
  const navigationQuery = params.toString();
  const state = usePolling(useCallback(signal => apiClient.get<JobYieldResponse>(
    `/workers/yields${queryString ? `?${queryString}` : ''}`, signal), [queryString]),
    {interval: 5000, enabled: true, cacheKey: JSON.stringify(['job-yields', queryString])});
  const filterTitle = columnFilterTitles(params, next => {
    setPagination(p => ({...p, current: 1}));
    setParams(next);
  });
  return <div className="space-y-6">
    <PageHeader title="任务释放记录" icon={<RotateCcw size={22}/>}
      subtitle="跟踪 Worker 会话结束后，任务恢复为可领取状态的进度与分区确认"
      onBack={() => navigate(params.get('returnTo')?.startsWith('/workers?') ? params.get('returnTo')! : '/workers')}
      actions={<Button onClick={state.refresh}>刷新</Button>}/>
    <RequestState state={{...state, loading: false}}/>
    <MetricStrip items={[
      {label: '释放记录', value: state.data?.total ?? '—', tone: 'brand'},
      {label: '等待释放', value: state.data?.yields.filter(plan => plan.status === JobYieldStatus.PENDING).length ?? '—', tone: 'warning'},
      {label: '已完成', value: state.data?.yields.filter(plan => plan.status === JobYieldStatus.COMPLETED).length ?? '—', tone: 'success'},
    ]}/>
    <ReturnContext params={params}/>
    <ContextBanner dismissKey="job-yield-guide" title="释放完成后，任务可由其他 Worker 重新领取"
      description="这里跟踪的是指定租约会话的释放进度，不是业务任务重试。最多展示最近 200 条匹配记录；离线保留期结束后随注册记录一并删除。" />
    <Card>
      <Table<JobYield> rowKey="yieldId" size="small" tableLayout="fixed" scroll={{x: 1208}}
      loading={state.loading} dataSource={(state.data?.yields ?? []).filter(y=>!selectedStatuses.length||selectedStatuses.some(status=>status===y.status))}
      locale={{emptyText: <Empty description={queryString || selectedStatuses.length ? '暂无匹配的任务释放记录，可在表头重置筛选' : '暂无任务释放记录'} image={Empty.PRESENTED_IMAGE_SIMPLE}/>}}
      pagination={{...pagination, onChange: (current, pageSize) => setPagination({current, pageSize}), showSizeChanger: true}}
      columns={[
        {title:filterTitle('Worker / 会话', [
          {key:'workerId',label:'Worker ID',placeholder:'输入完整 Worker ID'},
          {key:'workerLeaseToken',label:'租约 Token',placeholder:'输入完整正整数 Token',inputMode:'numeric',
            validate:value => /^[1-9]\d*$/.test(value) ? undefined : '请输入正整数 Token'},
        ]),key:'worker',width:230,render:(_,row)=><div className="wk-two-lines"><strong>{row.workerName}</strong><small title={row.workerId}>{row.workerId}</small><small><CopyableId id={row.workerLeaseToken} maxLength={22}/></small></div>},
        {title:filterTitle('集群 / 租户', [{key:'cluster',label:'所属集群',placeholder:'输入集群精确查询'},{key:'tenant',label:'所属租户',placeholder:'输入租户精确查询'}]),key:'scope',width:120,render:(_,row)=><div className="wk-two-lines"><span>{row.clusterId}</span><small>{row.tenantId}</small></div>},
        {title:'退出原因',dataIndex:'reason',width:95,render:reason=>reasons[reason as JobYieldReason]??reason},
        {title:filterTitle('释放状态', [{key:'status',label:'释放状态',type:'multiple',options:[
          {value:JobYieldStatus.PENDING,label:statuses[JobYieldStatus.PENDING].label},
          {value:JobYieldStatus.COMPLETED,label:statuses[JobYieldStatus.COMPLETED].label},
        ]}]),dataIndex:'status',width:105,render:status=><YieldStatus status={status}/>},
        {title:'分区确认',width:120,render:(_,row)=><Capacity active={row.acknowledgedPartitions} total={row.totalPartitions}/>},
        {title:'已释放任务',dataIndex:'releasedJobCount',width:95},
        {title:'退出时间',dataIndex:'createdAtEpochMillis',width:165,render:timestamp},
        {title:'释放 ID',dataIndex:'yieldId',width:168,render:(id:string)=><CopyableId id={id} to={`/workers/yields/${encodeURIComponent(id)}${navigationQuery?`?${navigationQuery}`:''}`}/>},
        {title:'操作',width:120,fixed:'right',render:(_,row)=><Button type="link" className="p-0" onClick={()=>navigate(`/workers/yields/${encodeURIComponent(row.yieldId)}${navigationQuery?`?${navigationQuery}`:''}`)}>分区确认详情</Button>},
      ]}/></Card>
    <SnapshotNote updated={state.lastUpdated}>记录以完整 Worker ID 和租约 Token 精确关联。</SnapshotNote>
  </div>;
};

export const JobYieldDetailPage: React.FC = () => {
  const navigate = useNavigate();
  const {yieldId = ''} = useParams();
  const [params] = useSearchParams();
  const state = usePolling(useCallback(signal => apiClient.get<JobYield>(
    `/workers/yields/${encodeURIComponent(yieldId)}`, signal), [yieldId]),
    {interval: 3000, enabled: !!yieldId, cacheKey: JSON.stringify(['job-yield', yieldId]),
      isTerminal: plan => plan.status === JobYieldStatus.COMPLETED});
  const plan = state.data;
  return <div className="space-y-6">
    <PageHeader title="任务释放详情" icon={<RotateCcw size={22}/>}
      subtitle={<CopyableId id={yieldId}/>}
      onBack={() => navigate(`/workers/yields${params.size ? `?${params}` : ''}`)}
      badges={plan && <YieldStatus status={plan.status}/>} actions={<Button onClick={state.refresh}>刷新</Button>}/>
    <RequestState state={state}/>
    {plan && <>
      {plan.status === JobYieldStatus.PENDING && <Alert type="info" showIcon message="尚有分区未确认，旧会话的任务将按分区逐步释放"
        description="任务释放能力关闭或分区不可达时，记录会保留并重试。分区已确认后，旧会话无法再次领取或提交任务。"/>}
      <MetricStrip items={[
        {label: '目标分区', value: plan.totalPartitions, tone: 'brand'},
        {label: '已确认分区', value: plan.acknowledgedPartitions, tone: 'success'},
        {label: '已释放任务', value: plan.releasedJobCount},
      ]}/>
      <DetailSection title="Worker 会话快照" description="Worker 退出时的身份和消费信息，离线保留期结束后随注册记录一并删除">
        <Descriptions size="small" column={{xs: 1, md: 2, lg: 3}}>
          <Descriptions.Item label="名称">{text(plan.workerName)}</Descriptions.Item>
          <Descriptions.Item label="Worker ID"><CopyableId id={plan.workerId}/></Descriptions.Item>
          <Descriptions.Item label="Worker Lease Token"><CopyableId id={plan.workerLeaseToken} maxLength={24}/></Descriptions.Item>
          <Descriptions.Item label="集群">{text(plan.clusterId)}</Descriptions.Item>
          <Descriptions.Item label="租户">{text(plan.tenantId)}</Descriptions.Item>
          <Descriptions.Item label="Job Type">{text(plan.jobType)}</Descriptions.Item>
          <Descriptions.Item label="注册时间">{formatDateTime(plan.workerSnapshot.registeredAt)}</Descriptions.Item>
          <Descriptions.Item label="最后续约">{formatDateTime(plan.workerSnapshot.lastRenewal)}</Descriptions.Item>
          <Descriptions.Item label="退出原因">{reasons[plan.reason] ?? plan.reason}</Descriptions.Item>
          <Descriptions.Item label="退出时间">{timestamp(plan.createdAtEpochMillis)}</Descriptions.Item>
          <Descriptions.Item label="完成时间">{timestamp(plan.completedAtEpochMillis)}</Descriptions.Item>
          <Descriptions.Item label="版本">{text(plan.workerSnapshot.clientVersion)}</Descriptions.Item>
        </Descriptions>
      </DetailSection>
      <DetailSection title="目标分区确认" description="每个分区在会话封禁与任务释放完成后确认">
        <Progress percent={plan.totalPartitions ? Math.round(plan.acknowledgedPartitions * 100 / plan.totalPartitions) : 100} size="small"/>
        <Table rowKey="partitionId" size="small" tableLayout="fixed" scroll={{x: 820}} dataSource={[...plan.partitions].sort((a,b)=>Number(b.status===JobYieldStatus.PENDING)-Number(a.status===JobYieldStatus.PENDING)||a.partitionId-b.partitionId)} pagination={{pageSize: 20}}
          expandable={{expandedRowRender:target=><Descriptions size="small" column={2}>
            <Descriptions.Item label="最后尝试">{timestamp(target.lastAttemptAtEpochMillis)}</Descriptions.Item>
            <Descriptions.Item label="确认时间">{timestamp(target.acknowledgedAtEpochMillis)}</Descriptions.Item>
            <Descriptions.Item label="暂停原因">{target.pauseReason||'—'}</Descriptions.Item>
            <Descriptions.Item label="最近错误">{target.lastError||'—'}</Descriptions.Item>
          </Descriptions>}}
          columns={[
            {title: '分区', dataIndex: 'partitionId', width: 75},
            {title: '状态', dataIndex: 'status', width: 100, render: status => <YieldStatus status={status}/>},
            {title: '等待原因 / 最近错误', width: 240, render: (_, target) => (target.pauseReason||target.lastError)?<div className="wk-two-lines"><span>{({BROKER_UNAVAILABLE:'Broker 暂不可达',FEATURE_DISABLED:'任务释放功能未启用'} as Record<string,string>)[target.pauseReason || target.lastError]||target.pauseReason||target.lastError}</span><small>{text(target.pauseReason || target.lastError)}</small></div>:'—'},
            {title: '已释放任务', dataIndex: 'releasedJobCount', width: 110},
            {title: '尝试次数', dataIndex: 'attempts', width: 90},
            {title: '下次自动尝试', width: 175, render: (_, target) => target.status === JobYieldStatus.PENDING ? timestamp(target.nextAttemptAtEpochMillis) : '—'},
          ]}/>
      </DetailSection>
    </>}
  </div>;
};
