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
import React, {useState} from 'react';
import {Tag} from 'antd';
import {Info, X} from 'lucide-react';

export function SnapshotNote({updated, interval = 5, children}: React.PropsWithChildren<{
  updated?: number;
  interval?: number;
}>) {
  return <div className="wk-snapshot">
    <span><i aria-hidden="true" />每 {interval} 秒自动刷新
      {updated && <> · {new Date(updated).toLocaleTimeString('zh-CN', {hour12: false})} 更新</>}
    </span>
    {children && <span>{children}</span>}
  </div>;
}

export function ContextBanner({title, description, action, tone = 'info', dismissKey}: {
  title: string;
  description?: React.ReactNode;
  action?: React.ReactNode;
  tone?: 'info' | 'warning' | 'success';
  dismissKey?: string;
}) {
  const storageKey = dismissKey ? `taskite-console-dismissed-hint:${dismissKey}` : undefined;
  const [dismissed, setDismissed] = useState(() => {
    try { return !!storageKey && localStorage.getItem(storageKey) === 'true'; }
    catch { return false; }
  });
  if (dismissed) return null;

  return <div className={`wk-context-banner ${tone}${storageKey ? ' is-dismissible' : ''}`}>
    <span className="wk-context-symbol"><Info size={16} aria-hidden="true" /></span>
    <div><strong>{title}</strong>{description && <p>{description}</p>}</div>
    {action && <div className="wk-context-action">{action}</div>}
    {storageKey && <button type="button" className="wk-context-close" aria-label={`关闭提示：${title}`} onClick={() => {
      setDismissed(true);
      try { localStorage.setItem(storageKey, 'true'); } catch { /* Still dismiss for this visit. */ }
    }}><X size={15} aria-hidden="true" /></button>}
  </div>;
}

export function Capacity({active, total}: {active: number; total: number}) {
  const percentage = total ? Math.min(100, active / total * 100) : 0;
  return <div className="wk-capacity">
    <span><b>{active}</b>{' '}<em>/ {total}</em></span>
    <div aria-hidden="true"><i style={{width: `${percentage}%`}} /></div>
  </div>;
}

const yieldFilterLabels = {
  cluster: '集群',
  tenant: '租户',
  workerId: 'Worker ID',
  workerLeaseToken: '租约 Token',
};

export function ReturnContext({params}: {params: URLSearchParams}) {
  const relevant = Object.entries(yieldFilterLabels).filter(([key]) => params.has(key));
  if (!relevant.length) return null;
  return <div className="wk-context-tags">
    <span>当前查询上下文</span>
    {relevant.map(([key, label]) => <Tag key={key}>{label} · {params.get(key)}</Tag>)}
  </div>;
}
