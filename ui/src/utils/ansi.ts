export interface AnsiSegment {
  text: string;
  className: string;
}

// eslint-disable-next-line no-control-regex
const ANSI_REGEX = /\x1b\[([0-9;]*)m/g;

export function stripAnsi(input: string): string {
  return input.replace(ANSI_REGEX, '');
}

/**
 * Safe ANSI SGR tokenizer that returns React-ready text spans (never HTML).
 */
export function parseAnsiSegments(input: string): AnsiSegment[] {
  const segments: AnsiSegment[] = [];
  let lastIndex = 0;
  let bold = false;
  let dim = false;
  let italic = false;
  let underline = false;
  let fg: number | null = null;
  let bg: number | null = null;

  const currentClass = () => {
    const cls: string[] = [];
    if (bold) cls.push('ansi-bold');
    if (dim) cls.push('ansi-dim');
    if (italic) cls.push('ansi-italic');
    if (underline) cls.push('ansi-underline');
    if (fg !== null) cls.push(`ansi-fg-${fg}`);
    if (bg !== null) cls.push(`ansi-bg-${bg}`);
    return cls.join(' ');
  };

  let match: RegExpExecArray | null;
  ANSI_REGEX.lastIndex = 0;
  while ((match = ANSI_REGEX.exec(input)) !== null) {
    if (match.index > lastIndex) {
      segments.push({
        text: input.slice(lastIndex, match.index),
        className: currentClass(),
      });
    }
    const raw = match[1];
    const codes = raw === '' ? [0] : raw.split(';').map((c) => Number.parseInt(c, 10));
    for (const code of codes) {
      if (code === 0 || Number.isNaN(code)) {
        bold = false;
        dim = false;
        italic = false;
        underline = false;
        fg = null;
        bg = null;
      } else if (code === 1) bold = true;
      else if (code === 2) dim = true;
      else if (code === 3) italic = true;
      else if (code === 4) underline = true;
      else if (code === 22) {
        bold = false;
        dim = false;
      } else if (code === 23) italic = false;
      else if (code === 24) underline = false;
      else if (code === 39) fg = null;
      else if (code === 49) bg = null;
      else if ((code >= 30 && code <= 37) || (code >= 90 && code <= 97)) fg = code;
      else if (code >= 40 && code <= 47) bg = code;
    }
    lastIndex = ANSI_REGEX.lastIndex;
  }

  if (lastIndex < input.length) {
    segments.push({
      text: input.slice(lastIndex),
      className: currentClass(),
    });
  }

  if (segments.length === 0) {
    segments.push({ text: '', className: '' });
  }

  return segments;
}
