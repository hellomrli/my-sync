import type { ReactNode } from "react";

export function Modal(props: {
  title: string;
  subtitle?: string;
  onClose: () => void;
  children: ReactNode;
  footer?: ReactNode;
  wide?: boolean;
}) {
  return (
    <div className="modal-overlay" onMouseDown={(e) => e.target === e.currentTarget && props.onClose()}>
      <div className={`modal ${props.wide ? "wide" : ""}`} role="dialog" aria-modal="true">
        <header className="modal-head">
          <div>
            <h2>{props.title}</h2>
            {props.subtitle && <p>{props.subtitle}</p>}
          </div>
          <button className="icon-btn" onClick={props.onClose} aria-label="关闭">
            ×
          </button>
        </header>
        <div className="modal-body">{props.children}</div>
        {props.footer && <footer className="modal-foot">{props.footer}</footer>}
      </div>
    </div>
  );
}

export function Badge(props: {
  tone?: "ok" | "warn" | "err" | "info" | "muted";
  children: ReactNode;
}) {
  return <span className={`badge ${props.tone ?? "muted"}`}>{props.children}</span>;
}

export function Progress(props: { value: number; indeterminate?: boolean }) {
  return (
    <div className="progress">
      <div
        className={`progress-fill ${props.indeterminate ? "indeterminate" : ""}`}
        style={{ width: props.indeterminate ? "35%" : `${Math.min(100, Math.max(0, props.value))}%` }}
      />
    </div>
  );
}

export function Empty(props: { title: string; hint?: string; action?: ReactNode }) {
  return (
    <div className="empty">
      <div className="empty-title">{props.title}</div>
      {props.hint && <div className="empty-hint">{props.hint}</div>}
      {props.action}
    </div>
  );
}

export function Field(props: {
  label: string;
  hint?: string;
  required?: boolean;
  children: ReactNode;
}) {
  return (
    <label className="field">
      <span className="field-label">
        {props.label}
        {props.required && <i className="req">*</i>}
      </span>
      {props.children}
      {props.hint && <span className="field-hint">{props.hint}</span>}
    </label>
  );
}

export function Spinner() {
  return <span className="spinner" />;
}
