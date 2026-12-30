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
 * Mirror 列表页面
 * 展示完整 Mirror 关系，支持创建与删除
 */

import React, { useState, useCallback, useEffect } from 'react';
import { Card, Table, Button, Form, Modal, Empty, Tag, Select, Alert, App } from 'antd';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { ArrowRight, Plus, Trash2, HardDrive } from 'lucide-react';
import { CopyableId } from '@/shared/ui/CopyableId';
import { ConfirmModal } from '@/shared/ui/ConfirmModal';
import { PageHeader, MetricStrip } from '@/shared/ui/DetailPrimitives';
import {apiClient, ApiError} from '@/shared/api/client';
import {usePolling} from '@/shared/hooks/usePolling';
import {RequestState, MutationError} from '@/shared/ui/RequestState';
import type { MirrorListResponse, MirrorItem, CreateMirrorRequest, ClusterListResponse } from '@/shared/api/types';
import {ContextBanner, SnapshotNote} from '@/shared/ui/InteractionPrimitives';
import {columnFilterTitles} from '@/shared/ui/ColumnFilters';

export const MirrorListPage: React.FC = () => {
  const navigate = useNavigate();
  const {message} = App.useApp();
  const [createOpen, setCreateOpen] = useState(false);
  const [deleteTarget, setDeleteTarget] = useState<MirrorItem | null>(null);
  const [lastDeleted, setLastDeleted] = useState<MirrorItem | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const [params, setParams] = useSearchParams();
  const source = params.get('sourceClusterId') || '';
  const target = params.get('targetClusterId') || '';
  const detailPath = (id: string) => `/subscriptions/mirrors/${encodeURIComponent(id)}${params.size ? `?${params}` : ''}`;
  const [pagination, setPagination] = useState({current: 1, pageSize: 10});
  const state = usePolling(useCallback((signal: AbortSignal) => {
    const query = new URLSearchParams();
    if (source) query.set('sourceClusterId', source);
    if (target) query.set('targetClusterId', target);
    return apiClient.get<MirrorListResponse>(`/broker/job-subscription-mirrors${query.size ? `?${query}` : ''}`, signal);
  }, [source, target]), {interval: 5000, enabled: true, cacheKey: JSON.stringify(['mirrors', source, target])});
  const mirrorList = state.data;
  const mirrors = mirrorList?.mirrors ?? [];
  const filterTitle = columnFilterTitles(params, next => {
    setPagination(p => ({...p, current: 1}));
    setParams(next);
  });
  const [createError, setCreateError] = useState<unknown>(null);
  const [form] = Form.useForm();
  const clusterState = usePolling(useCallback((signal: AbortSignal) =>
    apiClient.get<ClusterListResponse>('/broker/clusters', signal), []), {interval: 5000, enabled: createOpen});
  const sourceClusterId = Form.useWatch('sourceClusterId', form);
  const targetClusterId = Form.useWatch('targetClusterId', form);
  const clusters = clusterState.data?.clusters ?? [];
  const clusterOptions = clusters.map(cluster => ({value: cluster.clusterId, label: cluster.clusterId}));
  const clustersUnavailable = !clusterState.data || clusterState.loading || clusterState.stale || !!clusterState.error;
  const validSelection = !clustersUnavailable && sourceClusterId && targetClusterId
    && sourceClusterId !== targetClusterId
    && clusters.some(cluster => cluster.clusterId === sourceClusterId)
    && clusters.some(cluster => cluster.clusterId === targetClusterId);
  useEffect(() => {
    if (!createOpen || !clusterState.data || clusterState.stale || clusterState.error) return;
    for (const name of ['sourceClusterId', 'targetClusterId']) {
      const value = form.getFieldValue(name);
      if (value && !clusterState.data.clusters.some(cluster => cluster.clusterId === value)) {
        form.setFields([{name, value: undefined, errors: ['所选集群已不存在，请重新选择']}]);
      }
    }
  }, [createOpen, clusterState.data, clusterState.stale, clusterState.error, form]);

  const handleCreate = async (values: CreateMirrorRequest) => {
    if (submitting || (createError instanceof ApiError && createError.outcomeUnknown)) return;
    setSubmitting(true);
    setCreateError(null);
    try {
      const latest = await apiClient.get<ClusterListResponse>('/broker/clusters');
      if (values.sourceClusterId === values.targetClusterId
        || !latest.clusters.some(cluster => cluster.clusterId === values.sourceClusterId)
        || !latest.clusters.some(cluster => cluster.clusterId === values.targetClusterId)) {
        clusterState.refresh();
        throw new ApiError('请选择两个不同的现有集群，所选集群可能已被删除', 409, 'INVALID_CLUSTER_SELECTION');
      }
      const result = await apiClient.post<MirrorItem>('/broker/job-subscription-mirrors', values);
      setCreateOpen(false);
      form.resetFields();
      message.success(result.created === false ? '关系已存在，已打开现有 Mirror。' : 'Mirror 关系已建立；请继续查看任务订阅分发确认。');
      navigate(detailPath(result.mirrorKey), {state: {creationResult: result.created}});
    } catch (error) {setCreateError(error);}
    finally {setSubmitting(false);}
  };

  const handleDelete = async () => {
    if (!deleteTarget) return;
    await apiClient.delete(`/broker/job-subscription-mirrors/${encodeURIComponent(deleteTarget.mirrorKey)}`);
    setLastDeleted(deleteTarget);
    setDeleteTarget(null);
    state.refresh();
  };
  return (
    <div className="mirror-list-page space-y-6">
      <RequestState state={{...state, loading: false}} />
      <PageHeader title="Mirror 关系" icon={<HardDrive size={22} />}
        subtitle="建立集群间的单向任务订阅关系，再到任务订阅详情确认分发结果。"
        actions={<Button type="primary" icon={<Plus size={14} />} onClick={() => {setCreateError(null); setCreateOpen(true);}}>
          创建 Mirror
        </Button>} />

      <MetricStrip separated items={[
        {label: '匹配关系', value: mirrorList ? mirrors.length : '—', tone: 'brand'},
        {label: '源集群', value: mirrorList ? new Set(mirrors.map(m => m.sourceClusterId)).size : '—'},
        {label: '目标集群', value: mirrorList ? new Set(mirrors.map(m => m.targetClusterId)).size : '—'},
      ]} />
      {lastDeleted && <div role="status" aria-label="Mirror 删除成功">
        <ContextBanner tone="success" title={`已删除关系 · ${lastDeleted.sourceClusterId} → ${lastDeleted.targetClusterId}`}
          description="已分发的任务订阅仍可在 任务订阅列表查看。" />
      </div>}
      <Card className="mirror-list-card">
          <Table<MirrorItem>
            dataSource={mirrors}
            loading={state.loading}
            rowKey="mirrorKey"
            className="mirror-list-table"
            scroll={{x: 800}}
            pagination={{...pagination, onChange: (current, pageSize) => setPagination({current, pageSize})}}
            locale={{emptyText: <Empty description={source || target ? '暂无符合条件的 Mirror 关系，可在表头重置筛选' : '暂无 Mirror 关系'}
              image={Empty.PRESENTED_IMAGE_SIMPLE} />}}
            onRow={(record) => ({
              onClick: (event) => {
                if (!(event.target instanceof Element) || !event.target.closest('a, button')) navigate(detailPath(record.mirrorKey));
              },
              className: 'cursor-pointer',
            })}
            columns={[
              {title: filterTitle('单向任务订阅关系', [
                {key: 'sourceClusterId', label: '源集群', placeholder: '输入源集群精确查询'},
                {key: 'targetClusterId', label: '目标集群', placeholder: '输入目标集群精确查询'},
              ]), key: 'direction', width: 250, render: (_, record) => <div className="wk-mirror-cell">
                <span><small>源集群</small><strong title={record.sourceClusterId}>{record.sourceClusterId}</strong></span>
                <ArrowRight size={18} aria-hidden="true" />
                <span><small>目标集群</small><strong title={record.targetClusterId}>{record.targetClusterId}</strong></span>
              </div>},
              {title: 'Mirror Key', dataIndex: 'mirrorKey', width: 220,
                render: (id: string) => <CopyableId id={id} maxLength={23} to={detailPath(id)} />},
              {title: '关系状态', dataIndex: 'status', width: 105,
                render: (status: string) => <Tag color={status === 'ACTIVE' ? 'success' : 'default'}>{status}</Tag>},
              {title: '操作', key: 'actions', width: 225, render: (_, record) => <div className="wk-row-actions">
                <Button type="link" size="small" onClick={() => navigate(`/subscriptions/distributions?${new URLSearchParams({
                  clusterId: record.targetClusterId, sourceClusterId: record.sourceClusterId,
                  creationType: 'MIRROR', fromMirror: record.mirrorKey,
                })}`)}>关联任务订阅</Button>
                <Button type="link" size="small" onClick={() => navigate(detailPath(record.mirrorKey))}>关系详情</Button>
                <Button danger type="text" size="small" aria-label={`删除 ${record.sourceClusterId} 到 ${record.targetClusterId} 的 Mirror`}
                  onClick={() => setDeleteTarget(record)}>删除</Button>
              </div>},
            ]}
          />
      </Card>
      <SnapshotNote updated={state.lastUpdated}>每条关系都是源 → 目标，反向同步需要另一条关系。</SnapshotNote>

      {/* Create Modal */}
      <Modal
        className="console-modal"
        width={560}
        open={createOpen}
        title={
          <div className="flex items-center gap-2">
            <span className="object-icon"><HardDrive size={22} /></span>
            <span>创建 Mirror</span>
          </div>
        }
        onCancel={() => { if (!submitting) {setCreateOpen(false); form.resetFields();} }}
        onOk={() => form.submit()}
        confirmLoading={submitting}
        okButtonProps={{'aria-label': '创建', disabled: !validSelection || (createError instanceof ApiError && createError.outcomeUnknown)}}
        okText="创建"
        cancelText="取消"
        destroyOnClose
      >
        <MutationError error={createError} />
        <p className="text-xs text-[hsl(var(--muted-foreground))] mb-5">从当前已有集群中选择源与目标，建立单向任务订阅同步关系。</p>
        <RequestState state={clusterState} />
        {!clustersUnavailable && clusters.length < 2 && <Alert className="mb-4" type="info" showIcon
          message="至少需要两个现有集群才能创建 Mirror" />}
        <Form form={form} layout="vertical" onFinish={handleCreate} className="pt-2">
          <div className="wk-mirror-preview"><span><small>源集群</small><strong>{sourceClusterId||'选择源集群'}</strong></span><div><ArrowRight size={23}/><small>单向任务订阅关系</small></div><span><small>目标集群</small><strong>{targetClusterId||'选择目标集群'}</strong></span></div>
          <Form.Item
            name="sourceClusterId"
            label="源集群 ID"
            rules={[{ required: true, message: '请选择源集群' }]}
          >
            <Select aria-label="源集群 ID" showSearch allowClear optionFilterProp="label" placeholder="选择源集群"
              disabled={submitting || clustersUnavailable}
              options={clusterOptions.filter(option => option.value !== targetClusterId)}
              notFoundContent={<Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="没有可选的源集群" />} />
          </Form.Item>
          <Form.Item
            name="targetClusterId"
            label="目标集群 ID"
            rules={[
              { required: true, message: '请选择目标集群' },
              ({ getFieldValue }) => ({
                validator(_, value) {
                  if (!value || value !== getFieldValue('sourceClusterId')) return Promise.resolve();
                  return Promise.reject(new Error('源和目标不能相同'));
                },
              }),
            ]}
          >
            <Select aria-label="目标集群 ID" showSearch allowClear optionFilterProp="label" placeholder="选择目标集群"
              disabled={submitting || clustersUnavailable}
              options={clusterOptions.filter(option => option.value !== sourceClusterId)}
              notFoundContent={<Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="没有可选的目标集群" />} />
          </Form.Item>
        </Form>
        {targetClusterId&&clusters.find(c=>c.clusterId===targetClusterId)?.onlineBrokerCount===0&&<Alert type="warning" showIcon message="目标集群当前没有在线 Broker" description="即使关系已建立，任务订阅仍需等待目标分区恢复后确认。"/>}
      </Modal>

      {/* Delete Confirm */}
      <ConfirmModal
        open={!!deleteTarget}
        title={`删除 Mirror ${deleteTarget?.mirrorKey}`}
        content={
          <div className="space-y-2 text-sm">
            <p>确认删除以下 Mirror 关系？</p>
            <div className="flex items-center gap-2 p-2 rounded bg-[hsl(var(--muted))]">
              <strong>{deleteTarget?.sourceClusterId}</strong>
              <span className="text-[hsl(var(--muted-foreground))]">→</span>
              <strong>{deleteTarget?.targetClusterId}</strong>
            </div>
            <p className="text-[hsl(var(--warning))]">删除只删除关系，不撤回已分发的任务订阅。</p>
          </div>
        }
        confirmLabel="确认删除"
        danger
        onConfirm={handleDelete}
        onCancel={() => setDeleteTarget(null)}
      />
    </div>
  );
};
