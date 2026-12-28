import { useId } from 'react';

/**
 * Schedar brand mark — "Alpha-Star Timing Wheel"
 * An electric-blue open timing-wheel arc with a trigger ray pointing toward
 * the burnished-gold alpha star of Cassiopeia (Schedar).
 */
export function BrandCrest({ size = 28 }: { size?: number }) {
  const rawId = useId();
  const id = rawId.replace(/:/g, '');
  const bgId = `${id}-bg`;
  const arcId = `${id}-arc`;
  const starId = `${id}-star`;
  const rayId = `${id}-ray`;

  return (
    <svg viewBox="0 0 36 36" width={size} height={size} fill="none" aria-hidden="true">
      <defs>
        <linearGradient id={bgId} x1="4" y1="2" x2="32" y2="34" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#1e2430" />
          <stop offset="100%" stopColor="#0d0f13" />
        </linearGradient>
        <linearGradient id={arcId} x1="8" y1="26" x2="26" y2="10" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#0077cc" />
          <stop offset="55%" stopColor="#0091ed" />
          <stop offset="100%" stopColor="#8fd3ff" />
        </linearGradient>
        <linearGradient id={starId} x1="25.5" y1="5.5" x2="25.5" y2="15.5" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#fff6df" />
          <stop offset="55%" stopColor="#e6c58e" />
          <stop offset="100%" stopColor="#c99e5a" />
        </linearGradient>
        <linearGradient id={rayId} x1="17.2" y1="18.8" x2="22.4" y2="13.6" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#4db5f5" />
          <stop offset="100%" stopColor="#f6e2b8" />
        </linearGradient>
      </defs>
      <rect
        x="1"
        y="1"
        width="34"
        height="34"
        rx="9"
        fill={`url(#${bgId})`}
        stroke="rgba(255,255,255,0.12)"
        strokeWidth="1"
      />
      <path
        d="M26.5 17.5A9.4 9.4 0 1 1 18.5 9.5"
        stroke={`url(#${arcId})`}
        strokeWidth="2.4"
        strokeLinecap="round"
      />
      <path
        d="M10.4 18.8h1.5M12.4 23.6l1.1-1.1M17.2 25.6v-1.5"
        stroke="#8fd3ff"
        strokeOpacity="0.45"
        strokeWidth="1.25"
        strokeLinecap="round"
      />
      <path
        d="M17.2 18.8L22.2 13.8"
        stroke={`url(#${rayId})`}
        strokeWidth="2"
        strokeLinecap="round"
      />
      <circle cx="17.2" cy="18.8" r="2.3" fill="#4db5f5" />
      <path
        d="M25.5 5.5Q26.15 9.85 30.5 10.5Q26.15 11.15 25.5 15.5Q24.85 11.15 20.5 10.5Q24.85 9.85 25.5 5.5Z"
        fill={`url(#${starId})`}
      />
    </svg>
  );
}

const STROKE_PROPS = {
  fill: 'none',
  stroke: 'currentColor',
  strokeWidth: 1.75,
  strokeLinecap: 'round' as const,
  strokeLinejoin: 'round' as const,
};

export function IconMenu({ size = 17 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <path d="M4 7h16M4 12h16M4 17h16" />
    </svg>
  );
}

export function IconClose({ size = 16 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <path d="M18 6L6 18M6 6l12 12" />
    </svg>
  );
}

export function IconRefresh({ size = 15 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <path d="M20 12a8 8 0 1 1-2.34-5.66" />
      <path d="M20 4v4.5h-4.5" />
    </svg>
  );
}

export function IconSun({ size = 16 }: { size?: number }) {
  return (
    <svg className="icon-sun" viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <circle cx="12" cy="12" r="4" />
      <path d="M12 3v2M12 19v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M3 12h2M19 12h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41" />
    </svg>
  );
}

export function IconMoon({ size = 15 }: { size?: number }) {
  return (
    <svg className="icon-moon" viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <path d="M20.5 13.5A8.5 8.5 0 1 1 10.5 3.5a6.6 6.6 0 0 0 10 10z" />
    </svg>
  );
}

export function IconSearch({ size = 14 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <circle cx="11" cy="11" r="7.2" />
      <path d="M20 20l-3.7-3.7" />
    </svg>
  );
}

export function IconOverview({ size = 16 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <rect x="3.5" y="3.5" width="7" height="7" rx="2" />
      <rect x="13.5" y="3.5" width="7" height="7" rx="2" />
      <rect x="13.5" y="13.5" width="7" height="7" rx="2" />
      <rect x="3.5" y="13.5" width="7" height="7" rx="2" />
    </svg>
  );
}

export function IconClock({ size = 15 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <circle cx="12" cy="12" r="8.5" />
      <path d="M12 7.5V12l3 2" />
    </svg>
  );
}

export function IconTerminal({ size = 16 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <path d="M4.5 16.5L10 11 4.5 5.5" />
      <path d="M12 18.5h7.5" />
    </svg>
  );
}

export function IconServer({ size = 15 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <rect x="3" y="4" width="18" height="6.5" rx="2" />
      <rect x="3" y="13.5" width="18" height="6.5" rx="2" />
      <path d="M7 7.25h.01M7 16.75h.01" />
    </svg>
  );
}

export function IconPlay({ size = 15 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <path d="M7 5.5L18.5 12 7 18.5V5.5z" />
    </svg>
  );
}

export function IconActivity({ size = 15 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <path d="M3 12h3.5l2.5-7 5.5 14 2.5-7H21" />
    </svg>
  );
}

export function IconTrash({ size = 14 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <path d="M4 6.5h16" />
      <path d="M9 6.5V4.8A1.3 1.3 0 0 1 10.3 3.5h3.4A1.3 1.3 0 0 1 15 4.8v1.7" />
      <path d="M18.5 6.5l-.8 12.2a1.8 1.8 0 0 1-1.8 1.7H8.1a1.8 1.8 0 0 1-1.8-1.7L5.5 6.5" />
      <path d="M10 11v5.5M14 11v5.5" />
    </svg>
  );
}

export function IconShield({ size = 15 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <path d="M12 3l7 3v5c0 4.5-3 8.5-7 10-4-1.5-7-5.5-7-10V6l7-3z" />
      <path d="M9.5 12l1.8 1.8L15 10" />
    </svg>
  );
}

export function IconBell({ size = 15 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <path d="M18 8a6 6 0 1 0-12 0c0 7-3 9-3 9h18s-3-2-3-9" />
      <path d="M13.73 21a2 2 0 0 1-3.46 0" />
    </svg>
  );
}

export function IconWorkflow({ size = 15 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <rect x="3" y="4" width="6.5" height="5" rx="1.5" />
      <rect x="14.5" y="4" width="6.5" height="5" rx="1.5" />
      <rect x="8.75" y="15" width="6.5" height="5" rx="1.5" />
      <path d="M9.5 6.5h5" />
      <path d="M6.25 9v2.25a1.5 1.5 0 0 0 1.5 1.5h8.5a1.5 1.5 0 0 0 1.5-1.5V9" />
      <path d="M12 12.75V15" />
    </svg>
  );
}

export function IconBackfill({ size = 15 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <path d="M3.5 12a8.5 8.5 0 1 0 2.5-6.02L3.5 8.5" />
      <path d="M3.5 3.5v5h5" />
      <path d="M12 7.5V12l3 2" />
    </svg>
  );
}

export function IconLayout({ size = 15 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <rect x="3" y="8" width="5.5" height="8" rx="1.5" />
      <rect x="15.5" y="3.5" width="5.5" height="6.5" rx="1.5" />
      <rect x="15.5" y="14" width="5.5" height="6.5" rx="1.5" />
      <path d="M8.5 12h3.5M12 6.75v10.5M12 6.75h3.5M12 17.25h3.5" />
    </svg>
  );
}

export function IconWebhook({ size = 15 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <path d="M10 13a5 5 0 0 0 7.54.54l2.5-2.5a5 5 0 0 0-7.07-7.07l-1.42 1.41" />
      <path d="M14 11a5 5 0 0 0-7.54-.54l-2.5 2.5a5 5 0 0 0 7.07 7.07l1.41-1.41" />
    </svg>
  );
}

export function IconPlus({ size = 14 }: { size?: number }) {
  return (
    <svg viewBox="0 0 24 24" width={size} height={size} {...STROKE_PROPS}>
      <path d="M12 5v14M5 12h14" />
    </svg>
  );
}
