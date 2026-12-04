import { useSyncExternalStore } from 'react';
import {
  AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent, AlertDialogDescription,
  AlertDialogFooter, AlertDialogHeader, AlertDialogTitle, Toaster, buttonVariants,
} from '@databricks/appkit-ui/react';
import { getPending, settle, subscribe } from './feedback';

/** Mount once at the app root. */
export function FeedbackHost() {
  const p = useSyncExternalStore(subscribe, getPending);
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
