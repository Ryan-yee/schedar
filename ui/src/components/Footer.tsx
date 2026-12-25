import type { ConnectionState } from '../types/api';
import { formatDateTime } from '../utils/format';

interface FooterProps {
  connectionState: ConnectionState;
  lastUpdated: Date | null;
}

export function Footer({ connectionState, lastUpdated }: FooterProps) {
  const connLabel =
    connectionState === 'ok'
      ? 'Connected'
      : connectionState === 'err'
        ? 'Disconnected'
        : 'Connecting…';

  return (
    <footer className="nh-footer">
      <div className="nh-footer-inner">
        <div className="footer-status">
          <div className="conn-indicator" id="conn-indicator" data-state={connectionState} title="API polling status">
            <span className="conn-dot" />
            <span>{connLabel}</span>
          </div>
          <span className="footer-sep" aria-hidden="true">
            ·
          </span>
          <span className="footer-meta">
            {lastUpdated ? `Synced ${formatDateTime(lastUpdated.getTime())}` : 'Never synced'}
          </span>
        </div>

        <div className="footer-links">
          <a href="./api/v1/openapi.json" id="link-openapi" target="_blank" rel="noopener noreferrer">
            OpenAPI
          </a>
          <span aria-hidden="true">·</span>
          <a href="./metrics" target="_blank" rel="noopener noreferrer">
            Metrics
          </a>
          <span aria-hidden="true">·</span>
          <a href="./healthz" target="_blank" rel="noopener noreferrer">
            Health
          </a>
        </div>
      </div>
    </footer>
  );
}
