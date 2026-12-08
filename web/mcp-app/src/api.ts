import {
  App,
  applyDocumentTheme,
  applyHostStyleVariables,
  type McpUiHostContext,
} from '@modelcontextprotocol/ext-apps';
import type { CallToolResultLike } from './types';

export const app = new App({ name: 'Delta', version: '0.2.0' }, {});

export function applyTheme(ctx?: McpUiHostContext): void {
  if (!ctx) return;
  if (ctx.theme) {
    applyDocumentTheme(ctx.theme);
  }
  if (ctx.styles?.variables) {
    applyHostStyleVariables(ctx.styles.variables);
  }
}

export function escapeHtml(s: unknown): string {
  return String(s ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

export function parseResultPayload<T>(res: CallToolResultLike | undefined): T | null {
  if (!res) return null;
  if (res.structuredContent && typeof res.structuredContent === 'object') {
    return res.structuredContent as unknown as T;
  }
  const text = res.content?.find((c) => typeof c.text === 'string')?.text;
  if (!text) return null;
  try {
    return JSON.parse(text) as T;
  } catch {
    return null;
  }
}

function extractTextError(res: CallToolResultLike | undefined): string {
  const text = res?.content?.find((c) => typeof c.text === 'string')?.text;
  return text || 'Tool call failed';
}

export async function callTool<T>(name: string, args: Record<string, unknown> = {}): Promise<T> {
  const res = (await app.callServerTool({ name, arguments: args })) as CallToolResultLike;
  if (res?.isError) {
    throw new Error(extractTextError(res));
  }
  const parsed = parseResultPayload<T>(res);
  if (parsed === null) {
    throw new Error(`Unexpected response from ${name}`);
  }
  return parsed;
}

export async function copyText(text: string): Promise<boolean> {
  try {
    if (navigator.clipboard?.writeText) {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch {
    // Fallback handled by caller
  }
  return false;
}
