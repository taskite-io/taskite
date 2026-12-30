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
 * Mirror 详情页面
 * 按 mirrorKey 查询完整信息
 */

import {JobSubscriptionCreationType} from '@/shared/api/enums';
import React, { useCallback, useState } from 'react';
import { Descriptions, Tag, Button, Empty } from 'antd';
import { useParams, useNavigate, useSearchParams, useLocation, useNavigationType } from 'react-router-dom';
import { HardDrive, ArrowRight, Server } from 'lucide-react';
import { CopyableId } from '@/shared/ui/CopyableId';
import { StatusTag } from '@/shared/ui/StatusTag';
import { PageHeader, DetailSection } from '@/shared/ui/DetailPrimitives';
import { usePolling } from '@/shared/hooks/usePolling';
import { apiClient } from '@/shared/api/client';
import { RequestState } from '@/shared/ui/RequestState';
import type { MirrorItem } from '@/shared/api/types';
import {ContextBanner, SnapshotNote} from '@/shared/ui/InteractionPrimitives';

export const MirrorDetailPage: React.FC = () => {
  const { mirrorKey } = useParams<{ mirrorKey: string }>();
  const navigate = useNavigate();
  const [params] = useSearchParams();
  const location = useLocation();
  const navigationType = useNavigationType();
  const creationResult = (location.state as {creationResult?: boolean} | null)?.creationResult;
  const [dismissedNoticeKey, setDismissedNoticeKey] = useState<string>();
  // Reload and history traversal are POP, even when the entry retains its creation state.
  const showCreationNotices = navigationType === 'PUSH' && creationResult === true && dismissedNoticeKey !== location.key;

  const fetchMirror = useCallback(async (signal: AbortSignal) => {
    return apiClient.get<MirrorItem>(`/broker/job-subscription-mirrors/${encodeURIComponent(mirrorKey || '')}`, signal);
  }, [mirrorKey]);

  const mirror = usePolling(fetchMirror, { interval: 5000, enabled: !!mirrorKey, cacheKey: JSON.stringify(['mirror', mirrorKey]) });

  return (
    <div className="space-y-6">
      <PageHeader title="Mirror 详情" icon={<HardDrive size={22} />}
        subtitle={<>Mirror Key · <CopyableId id={mirrorKey || ''} maxLength={36} /></>}
        onBack={() => navigate(`/subscriptions/mirrors${params.size?`?${params}`:''}`)}
        badges={mirror.data && <StatusTag status={mirror.data.status} />}
        actions={mirror.data && <Button type="primary" onClick={() => navigate(`/subscriptions/distributions?${new URLSearchParams({
          clusterId: mirror.data!.targetClusterId, sourceClusterId: mirror.data!.sourceClusterId, creationType: JobSubscriptionCreationType.MIRROR, fromMirror: mirror.data!.mirrorKey,
        })}`)}>查看任务订阅分发</Button>} />

      <RequestState state={{...mirror, refresh: () => {
        setDismissedNoticeKey(location.key);
        mirror.refresh();
      }}} />
      {mirror.data ? (
        <>
          {showCreationNotices && <>
            <ContextBanner tone="success" title="Mirror 关系已创建"
              description="下方是本次提交返回的关系。继续查看任务订阅分发，确认目标集群中的实际资产状态。" />
            <ContextBanner title="关系已建立，任务订阅是否就绪仍以分区 ACK 为准"
              description="查看任务订阅分发会自动带入目标集群、源集群与 Mirror 来源筛选。该关系不提供 Broker 复制偏移量或消费延迟。" />
          </>}
          <div className="mirror-route">
            <div className="mirror-endpoint">
              <span className="object-icon"><Server size={22} /></span>
              <div className="object-eyebrow">SOURCE / 源集群</div>
              <div className="mirror-endpoint-name">{mirror.data.sourceClusterId}</div>
              <Button type="link" size="small" className="p-0 mt-2" onClick={() => navigate(`/clusters/${encodeURIComponent(mirror.data!.sourceClusterId)}`)}>查看集群 <ArrowRight size={12} /></Button>
            </div>
            <div className="mirror-route-connector" aria-label="源集群单向同步至目标集群">
              <div className="mirror-route-arrow"><ArrowRight size={24} /></div>
              <span className="mirror-route-caption">单向同步</span>
            </div>
            <div className="mirror-endpoint">
              <span className="object-icon"><Server size={22} /></span>
              <div className="object-eyebrow">TARGET / 目标集群</div>
              <div className="mirror-endpoint-name">{mirror.data.targetClusterId}</div>
              <Button type="link" size="small" className="p-0 mt-2" onClick={() => navigate(`/clusters/${encodeURIComponent(mirror.data!.targetClusterId)}`)}>查看集群 <ArrowRight size={12} /></Button>
            </div>
          </div>
        <DetailSection title="关系信息" description="任务订阅由源集群单向同步至目标集群">
          <Descriptions size="small" column={{ xs: 1, sm: 2, lg: 3 }} layout="vertical">
            <Descriptions.Item label="Mirror Key">
              <CopyableId id={mirror.data.mirrorKey} maxLength={30} />
            </Descriptions.Item>
            <Descriptions.Item label="状态">
              <StatusTag status={mirror.data.status} />
            </Descriptions.Item>
            <Descriptions.Item label="创建结果">
              {(creationResult ?? mirror.data.created) === true ? (
                <Tag color="success" className="rounded-full">新建</Tag>
              ) : (creationResult ?? mirror.data.created) === false ? (
                <Tag className="rounded-full">已存在</Tag>
              ) : '-'}
            </Descriptions.Item>
            <Descriptions.Item label="源集群">
              <Tag className="rounded-full" color="blue">{mirror.data.sourceClusterId}</Tag>
            </Descriptions.Item>
            <Descriptions.Item label="目标集群">
              <Tag className="rounded-full" color="green">{mirror.data.targetClusterId}</Tag>
            </Descriptions.Item>
            <Descriptions.Item label="同步方向">单向同步</Descriptions.Item>
          </Descriptions>
        </DetailSection>
        <SnapshotNote updated={mirror.lastUpdated}>单向关系；删除关系不会撤回已经分发的任务订阅。</SnapshotNote>
        </>
      ) : !mirror.loading && !mirror.error ? (
        <Empty description="未找到 Mirror" image={Empty.PRESENTED_IMAGE_SIMPLE} />
      ) : null}
    </div>
  );
};
