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
import React, {useCallback, useId, useRef, useState} from 'react';
import {Button, Checkbox, Dropdown, Input, Radio} from 'antd';
import {Filter} from 'lucide-react';

type FilterOption = {value: string; label: string; count?: number};
type TextFilter = {
  key: string; label: string; type?: 'text'; placeholder: string;
  inputMode?: React.InputHTMLAttributes<HTMLInputElement>['inputMode'];
  validate?: (value: string) => string | undefined;
};
type ChoiceFilter = {
  key: string; label: string; type: 'single' | 'multiple'; options: readonly FilterOption[];
  allLabel?: string; total?: number;
};
type FilterField = TextFilter | ChoiceFilter;
type FilterValues = Record<string, string[]>;

function isChoice(field: FilterField): field is ChoiceFilter {
  return field.type === 'single' || field.type === 'multiple';
}

function appliedValues(fields: readonly FilterField[], params: URLSearchParams): FilterValues {
  return Object.fromEntries(fields.map(field => {
    const values = field.type === 'multiple' ? params.getAll(field.key) : [params.get(field.key) || ''];
    return [field.key, [...new Set(values)].filter(value => value &&
      (!isChoice(field) || field.options.some(option => option.value === value)))];
  }));
}

function firstInput(panel: HTMLFormElement) {
  const first = panel.querySelector('input');
  return first?.type === 'radio' ? panel.querySelector<HTMLInputElement>('input[type="radio"]:checked') || first : first;
}

function OptionLabel({label, count}: {label: string; count?: number}) {
  return <>{label}{count != null && <span className="wk-column-filter-count" aria-hidden="true">{count}</span>}</>;
}

function ColumnFilter({title, fields, params, onChange}: {
  title: string; fields: readonly FilterField[]; params: URLSearchParams; onChange: (next: URLSearchParams) => void;
}) {
  const [open, setOpen] = useState(false);
  const [draft, setDraft] = useState<FilterValues>({});
  const id = useId();
  const trigger = useRef<HTMLButtonElement>(null);
  const focusFrame = useRef<number>();
  const mountPanel = useCallback((node: HTMLFormElement | null) => {
    if (focusFrame.current != null) cancelAnimationFrame(focusFrame.current);
    if (!node) return;
    // The portal may still be hidden when its form first mounts.
    const focusField = (framesLeft: number) => {
      focusFrame.current = requestAnimationFrame(() => {
        if (!node.isConnected || trigger.current?.getAttribute('aria-expanded') !== 'true') return;
        const input = firstInput(node);
        input?.focus({preventScroll: true});
        if (input && input !== document.activeElement && framesLeft > 1) focusField(framesLeft - 1);
      });
    };
    focusField(4);
  }, []);
  const applied = appliedValues(fields, params);
  const active = Object.values(applied).some(values => values.length > 0);
  const errorFor = (field: FilterField) => {
    if (isChoice(field)) return undefined;
    const value = draft[field.key]?.[0]?.trim();
    return value ? field.validate?.(value) : undefined;
  };
  const invalid = fields.some(field => !!errorFor(field));
  const update = (key: string, values: string[]) => setDraft(previous => ({...previous, [key]: values}));

  const close = () => {
    setOpen(false);
    trigger.current?.focus({preventScroll: true});
  };
  const commit = (values: FilterValues) => {
    const next = new URLSearchParams(params);
    for (const field of fields) {
      const cleaned = (values[field.key] ?? []).map(value => value.trim()).filter(Boolean);
      if (field.type !== 'multiple' && cleaned.length) {
        next.set(field.key, cleaned[0]);
      } else {
        next.delete(field.key);
        for (const value of cleaned) next.append(field.key, value);
      }
    }
    next.delete('page');
    onChange(next);
    close();
  };
  const triggerLabel = `按${title}筛选`;

  return <span className="wk-column-heading">
    <span>{title}</span>
    <Dropdown trigger={['click']} placement="bottom" open={open} destroyPopupOnHide
      onOpenChange={next => {
        if (next) setDraft(applied);
        setOpen(next);
      }}
      dropdownRender={() => <div role="dialog" aria-label={`${title}筛选`} id={id}>
        <form ref={mountPanel} className="wk-column-filter" onClick={event => event.stopPropagation()}
          onSubmit={event => {event.preventDefault(); if (!invalid) commit(draft);}}
          onKeyDown={event => {
            if (event.key === 'Escape') {
              event.stopPropagation();
              close();
            } else if (event.key === 'Tab') {
              // Keep the dropdown's menu shortcut from intercepting input-to-input tabbing.
              event.stopPropagation();
              const last = event.currentTarget.querySelector('button[type="submit"]:not(:disabled)')
                || event.currentTarget.querySelector('.wk-column-filter-reset');
              if ((event.shiftKey && event.target === firstInput(event.currentTarget)) || (!event.shiftKey && event.target === last)) {
                event.preventDefault();
                close();
              }
            }
          }}>
          {fields.map(field => {
            const values = draft[field.key] ?? [];
            const fieldError = errorFor(field);
            return <div key={field.key} className="wk-column-filter-field">
              {fields.length > 1 && (isChoice(field)
                ? <div className="wk-column-filter-label">{field.label}</div>
                : <label className="wk-column-filter-label" htmlFor={`${id}-${field.key}`}>{field.label}</label>)}
              {!isChoice(field) ? <Input id={`${id}-${field.key}`} aria-label={field.label}
                placeholder={field.placeholder} value={values[0] ?? ''} inputMode={field.inputMode} allowClear
                status={fieldError ? 'error' : undefined} aria-invalid={!!fieldError}
                aria-describedby={fieldError ? `${id}-${field.key}-error` : undefined}
                onChange={event => update(field.key, [event.target.value])}/>
                : field.type === 'single' ? <div role="radiogroup" aria-label={field.label} className="wk-column-filter-options">
                    {[{value: '', label: field.allLabel || '全部', count: field.total}, ...field.options].map(option =>
                      <Radio key={option.value} name={`${id}-${field.key}`} value={option.value}
                        checked={(values[0] ?? '') === option.value} onChange={() => update(field.key, option.value ? [option.value] : [])}
                        aria-description={option.count == null ? undefined : `共 ${option.count} 条`}>
                        <OptionLabel {...option}/>
                      </Radio>)}
                  </div>
                  : <div role="group" aria-label={field.label} className="wk-column-filter-options">
                    {field.options.map(option => <Checkbox key={option.value} checked={values.includes(option.value)}
                      onChange={event => update(field.key, event.target.checked ? [...values, option.value] : values.filter(value => value !== option.value))}>
                      <OptionLabel {...option}/>
                    </Checkbox>)}
                  </div>}
              {fieldError && <div id={`${id}-${field.key}-error`} className="wk-column-filter-error" role="alert">{fieldError}</div>}
            </div>;
          })}
          <div className="wk-column-filter-actions">
            <Button className="wk-column-filter-reset" size="small" aria-label="重置" onClick={() => commit({})}>重置</Button>
            <Button type="primary" size="small" htmlType="submit" aria-label="应用筛选" disabled={invalid}>筛选</Button>
          </div>
        </form>
      </div>}>
      <button ref={trigger} type="button" className={`wk-column-filter-trigger${active ? ' is-active' : ''}`}
        title={`${triggerLabel}${active ? '（已应用）' : ''}`} aria-label={triggerLabel}
        aria-description={active ? '已应用筛选' : undefined}
        aria-haspopup="dialog" aria-expanded={open} aria-controls={open ? id : undefined}
        onClick={event => event.stopPropagation()}>
        <Filter size={13} aria-hidden="true"/>
      </button>
    </Dropdown>
  </span>;
}

/** Render a filter in the relevant header without replacing unrelated URL parameters. */
export function columnFilterTitles(params: URLSearchParams, onChange: (next: URLSearchParams) => void) {
  return (title: string, fields: readonly FilterField[]) => <ColumnFilter {...{title, fields, params, onChange}}/>;
}
