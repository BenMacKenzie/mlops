import { useSyncExternalStore } from 'react';
import type { ReactNode } from 'react';
import { toast } from 'sonner';
import {
  AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent, AlertDialogDescription,
  AlertDialogFooter, AlertDialogHeader, AlertDialogTitle, Toaster, buttonVariants,
} from '@databricks/appkit-ui/react';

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
type Pending = ConfirmOptions & { resolve: (ok: boolean) => void };

let pending: Pending | null = null;
const listeners = new Set<() => void>();
const emit = () => listeners.forEach((l) => l());
const subscribe = (l: () => void) => { listeners.add(l); return () => { listeners.delete(l); }; };

export function confirmAction(options: ConfirmOptions): Promise<boolean> {
  return new Promise((resolve) => {
    pending?.resolve(false);
    pending = { ...options, resolve };
    emit();
  });
}

function settle(ok: boolean) {
  const p = pending;
  if (!p) return;
  pending = null;
  emit();
  p.resolve(ok);
}

/** Mount once at the app root. */
export function FeedbackHost() {
  const p = useSyncExternalStore(subscribe, () => pending);
  return (
    <>
      <Toaster theme="light" position="bottom-center" closeButton />
      <AlertDialog open={!!p} onOpenChange={(open) => { if (!open) settle(false); }}>
        <AlertDialogContent className="bg-card">
          <AlertDialogHeader>
            <AlertDialogTitle>{p?.title}</AlertDialogTitle>
            {p?.body && (
              <AlertDialogDescription className="whitespace-pre-line">{p.body}</AlertDialogDescription>
            )}
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel onClick={() => settle(false)}>{p?.cancelLabel ?? 'Cancel'}</AlertDialogCancel>
            <AlertDialogAction
              className={p?.destructive ? buttonVariants({ variant: 'destructive' }) : undefined}
              onClick={() => settle(true)}
            >
              {p?.confirmLabel}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </>
  );
}
