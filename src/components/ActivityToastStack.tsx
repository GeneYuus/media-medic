import {AlertCircle, CheckCircle2, Loader2, X} from 'lucide-react';
import {AnimatePresence, motion} from 'motion/react';
import {useActivity} from '../context/ActivityContext';
import {glassToastVariants} from '../lib/motion';
import {ArenaProgressBar} from './ArenaControls';

export function ActivityToastStack() {
  const {items, dismissActivity} = useActivity();

  return (
    <div
      role="region"
      aria-label="Activity notifications"
      aria-live="polite"
      className="w-full flex flex-col gap-2.5 items-end pointer-events-none"
    >
      <AnimatePresence initial={false}>
        {items.slice(0, 5).map((item) => {
          const isRunning = item.status === 'running';
          const isDone = item.status === 'done';
          const isError = item.status === 'error';

          return (
            <motion.div
              key={item.id}
              variants={glassToastVariants}
              initial="hidden"
              animate="visible"
              exit="exit"
              className="arena-panel rounded-[3px] pointer-events-auto w-full px-3.5 py-2.5 space-y-2"
            >
              <div className="flex items-start justify-between gap-2">
                <div className="flex items-start gap-2 min-w-0">
                  {isRunning ? (
                    <Loader2
                      className="h-4 w-4 text-[var(--arena-fg)] animate-spin shrink-0 mt-0.5"
                      aria-hidden="true"
                    />
                  ) : isDone ? (
                    <CheckCircle2
                      className="h-4 w-4 text-[var(--arena-green-3)] shrink-0 mt-0.5"
                      aria-hidden="true"
                    />
                  ) : (
                    <AlertCircle
                      className="h-4 w-4 text-[var(--arena-red-3)] shrink-0 mt-0.5"
                      aria-hidden="true"
                    />
                  )}
                  <div className="min-w-0">
                    <div className="text-[12px] font-semibold text-foreground truncate">
                      {item.label}
                    </div>
                    <div className="text-[11px] text-muted-foreground flex items-center gap-1.5 flex-wrap">
                      <span className="font-medium text-foreground/85">{item.stage}</span>
                      {item.detail && (
                        <>
                          <span aria-hidden="true">·</span>
                          <span className="truncate max-w-[200px]">{item.detail}</span>
                        </>
                      )}
                    </div>
                  </div>
                </div>

                <div className="flex items-center gap-1.5 shrink-0">
                  {isRunning && typeof item.percent === 'number' && (
                    <span className="arena-tabular text-[11px] text-muted-foreground">
                      {Math.round(item.percent)}%
                    </span>
                  )}
                  {item.cancellable && item.onCancel && (
                    <button
                      type="button"
                      onClick={() => void item.onCancel?.()}
                      className="text-[11px] font-medium text-[var(--arena-red-3)] hover:underline cursor-pointer"
                    >
                      Cancel
                    </button>
                  )}
                  <button
                    type="button"
                    onClick={() => dismissActivity(item.id)}
                    aria-label={`Dismiss ${item.label}`}
                    className="p-0.5 rounded-[3px] text-muted-foreground hover:text-foreground hover:bg-[var(--arena-surface-hover)] cursor-pointer"
                  >
                    <X className="h-3.5 w-3.5" aria-hidden="true" />
                  </button>
                </div>
              </div>

              {isRunning && (
                <ArenaProgressBar
                  value={item.percent ?? 0}
                  indeterminate={item.percent === null}
                  tone="info"
                />
              )}
              {isError && <ArenaProgressBar value={100} tone="danger" />}
            </motion.div>
          );
        })}
      </AnimatePresence>
    </div>
  );
}
