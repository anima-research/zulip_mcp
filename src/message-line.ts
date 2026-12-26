export interface MessageLineHead {
  id: number | string;
  time: string;
  stream: string | null;
  topic: string;
  author: string;
  mentioned: boolean;
  change?: 'edited' | 'moved' | 'deleted';
}

const FIRST_NON_C0_CONTROL = 0x20;
const DELETE = 0x7f;
const NEXT_LINE = 0x85;
const LINE_SEPARATOR = 0x2028;
const PARAGRAPH_SEPARATOR = 0x2029;

function isLineBreaking(codePoint: number): boolean {
  return (
    codePoint < FIRST_NON_C0_CONTROL ||
    codePoint === DELETE ||
    codePoint === NEXT_LINE ||
    codePoint === LINE_SEPARATOR ||
    codePoint === PARAGRAPH_SEPARATOR
  );
}

export function headerField(value: string): string {
  let out = '';
  let inRun = false;
  for (const ch of value) {
    if (isLineBreaking(ch.codePointAt(0) ?? 0)) {
      if (!inRun) out += ' ';
      inRun = true;
    } else {
      out += ch;
      inRun = false;
    }
  }
  return out;
}

export function authorField(name: string): string {
  return headerField(name).replace(/\[/g, '\\[');
}

export function messageLineHead(h: MessageLineHead): string {
  const where = h.stream === null ? '[DM]' : `[#${headerField(h.stream)} > ${headerField(h.topic)}]`;
  const mark = h.stream !== null && h.mentioned ? '(mention) ' : '';
  const change = h.change ? `[${h.change}] ` : '';
  const time = headerField(h.time);
  return `${authorField(h.author)}: ${change}[${time ? `${time} ` : ''}id=${h.id}] ${mark}${where} `;
}
