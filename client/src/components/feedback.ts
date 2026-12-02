import type { ReactNode } from 'react';
import { toast } from 'sonner';

// ── Toasts ──
// Replaces alert(). Errors stay until dismissed (they usually carry a message worth reading);
// confirmations fade on their own.
export const notify = {
  success: (message: string) => toast.success(message, { duration: 3000 }),
  info: (message: string) => toast(message, { duration: 4000 }),
  error: (message: string, description?: string) => toast.error(message, { description, duration: Infinity }),
};

/** "Deploy failed: <reason>" from a thrown value, without the `e: any` dance at each call site. */
export function errorMessage(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

// ── Confirm dialog ──
// Replaces confirm(). `await confirmAction({...})` resolves true only if the person clicks the
// confirm button; Cancel, Escape and clicking outside all resolve false.
type ConfirmOptions = {
  title: string;
  body?: ReactNode;
  confirmLabel: string;
  cancelLabel?: string;
  destructive?: boolean;
};
export type Pending = ConfirmOptions & { resolve: (ok: boolean) => void };

let pending: Pending | null = null;
const listeners = new Set<() => void>();
const emit = () => listeners.forEach((l) => l());
export const subscribe = (l: () => void) => { listeners.add(l); return () => { listeners.delete(l); }; };

export function confirmAction(options: ConfirmOptions): Promise<boolean> {
  return new Promise((resolve) => {
    pending?.resolve(false);
    pending = { ...options, resolve };
    emit();
  });
}

export function settle(ok: boolean) {
  const p = pending;
  if (!p) return;
  pending = null;
  emit();
  p.resolve(ok);
}

export const getPending = () => pending;
