import {
  Archive,
  Bell,
  ChevronDown,
  ChevronUp,
  RefreshCw,
  Send,
  Sliders,
} from 'lucide-react';
import {AnimatePresence, motion} from 'motion/react';
import {useCallback, useEffect, useState} from 'react';
import {disclosureFadeVariants} from '../../lib/motion';
import {
  archiveAndClearQueue,
  fetchFullRuntimeSettings,
  fetchNotificationConfig,
  fetchNotificationDeliveries,
  patchNotificationConfig,
  patchPipelineRuntimeSettings,
  triggerNotificationTest,
  type NotificationConfigResponse,
  type NotificationDeliveryRecord,
} from '../../lib/pipelineApi';
import {cn} from '../../lib/utils';
import {ArchiveConfirmModal, ArchiveLogsDrawer} from './ArchiveLogsDrawer';

function formatStamp(iso: string): string {
  if (!iso) return '—';
  const dt = new Date(iso);
  if (Number.isNaN(dt.getTime())) return iso;
  return dt.toLocaleString(undefined, {
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
  });
}

export function NotificationsPanel() {
  const [cfg, setCfg] = useState<NotificationConfigResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [savingNotif, setSavingNotif] = useState(false);
  const [testing, setTesting] = useState(false);
  const [savingPolicy, setSavingPolicy] = useState(false);
  const [banner, setBanner] = useState<{tone: 'ok' | 'err'; text: string} | null>(null);

  // Notification toggle & credential fields (blank preserves stored secret)
  const [telegramEnabled, setTelegramEnabled] = useState(false);
  const [telegramBotToken, setTelegramBotToken] = useState('');
  const [telegramChatId, setTelegramChatId] = useState('');
  const [telegramEditInterval, setTelegramEditInterval] = useState(8);
  const [telegramSilentUpdates, setTelegramSilentUpdates] = useState(true);
  const [telegramPingOnFailure, setTelegramPingOnFailure] = useState(true);
  const [telegramPingOnWatchdog, setTelegramPingOnWatchdog] = useState(true);
  const [telegramPingOnReady, setTelegramPingOnReady] = useState(true);
  const [telegramIncludeHashtags, setTelegramIncludeHashtags] = useState(true);

  const [ntfyEnabled, setNtfyEnabled] = useState(false);
  const [ntfyUrl, setNtfyUrl] = useState('https://ntfy.sh');
  const [ntfyTopic, setNtfyTopic] = useState('');
  const [ntfyToken, setNtfyToken] = useState('');

  const [discordEnabled, setDiscordEnabled] = useState(false);
  const [discordWebhookUrl, setDiscordWebhookUrl] = useState('');

  const [webhookEnabled, setWebhookEnabled] = useState(false);
  const [statusWebhookUrl, setStatusWebhookUrl] = useState('');

  // Event subscription checkboxes
  const [notifyOnDownload, setNotifyOnDownload] = useState(true);
  const [notifyOnDirectPlayReady, setNotifyOnDirectPlayReady] = useState(true);
  const [notifyOnRemuxProgress, setNotifyOnRemuxProgress] = useState(true);
  const [notifyOnRemuxComplete, setNotifyOnRemuxComplete] = useState(true);
  const [notifyOnFailure, setNotifyOnFailure] = useState(true);
  const [notifyOnWatchdogSuspend, setNotifyOnWatchdogSuspend] = useState(true);

  // Persistent Remux Policy settings (Pass 9/13)
  const [arrAutoRemuxOnImport, setArrAutoRemuxOnImport] = useState(true);
  const [keepLosslessAudioDefault, setKeepLosslessAudioDefault] = useState(false);
  const [foreignDefaultAudio, setForeignDefaultAudio] = useState<'original' | 'english'>('original');
  const [alwaysUseStaging, setAlwaysUseStaging] = useState(true);

  // Layer 2: delivery log
  const [deliveriesOpen, setDeliveriesOpen] = useState(false);
  const [deliveriesLoading, setDeliveriesLoading] = useState(false);
  const [deliveries, setDeliveries] = useState<NotificationDeliveryRecord[]>([]);

  // Safe archive-and-clear modal
  const [clearModalOpen, setClearModalOpen] = useState(false);
  const [clearingDeliveries, setClearingDeliveries] = useState(false);
  const [archiveRefreshSignal, setArchiveRefreshSignal] = useState(0);

  const hydrateConfig = useCallback((data: NotificationConfigResponse) => {
    setCfg(data);
    setTelegramEnabled(Boolean(data.telegram_enabled));
    setTelegramEditInterval(Number(data.telegram_edit_interval_sec || 8));
    setTelegramSilentUpdates(Boolean(data.telegram_silent_updates));
    setTelegramPingOnFailure(Boolean(data.telegram_ping_on_failure));
    setTelegramPingOnWatchdog(Boolean(data.telegram_ping_on_watchdog));
    setTelegramPingOnReady(Boolean(data.telegram_ping_on_ready));
    setTelegramIncludeHashtags(Boolean(data.telegram_include_hashtags));

    setNtfyEnabled(Boolean(data.ntfy_enabled));
    setNtfyUrl(data.ntfy_url || 'https://ntfy.sh');

    setDiscordEnabled(Boolean(data.discord_enabled));
    setWebhookEnabled(Boolean(data.webhook_enabled));

    setNotifyOnDownload(Boolean(data.notify_on_download));
    setNotifyOnDirectPlayReady(Boolean(data.notify_on_direct_play_ready));
    setNotifyOnRemuxProgress(Boolean(data.notify_on_remux_progress));
    setNotifyOnRemuxComplete(Boolean(data.notify_on_remux_complete));
    setNotifyOnFailure(Boolean(data.notify_on_failure));
    setNotifyOnWatchdogSuspend(Boolean(data.notify_on_watchdog_suspend));
  }, []);

  const loadAll = useCallback(async () => {
    setLoading(true);
    try {
      const [notif, runtime] = await Promise.all([
        fetchNotificationConfig(),
        fetchFullRuntimeSettings(),
      ]);
      hydrateConfig(notif);
      setArrAutoRemuxOnImport(Boolean(runtime.arr_auto_remux_on_import ?? true));
      setKeepLosslessAudioDefault(Boolean(runtime.keep_lossless_audio_default ?? false));
      setForeignDefaultAudio(
        runtime.foreign_default_audio === 'english' ? 'english' : 'original',
      );
      setAlwaysUseStaging(Boolean(runtime.always_use_staging ?? true));
    } catch (err) {
      setBanner({
        tone: 'err',
        text: err instanceof Error ? err.message : 'Unable to load notification settings.',
      });
    } finally {
      setLoading(false);
    }
  }, [hydrateConfig]);

  const loadDeliveries = useCallback(async () => {
    setDeliveriesLoading(true);
    try {
      const res = await fetchNotificationDeliveries(50);
      setDeliveries(res.items);
    } catch (err) {
      setBanner({
        tone: 'err',
        text: err instanceof Error ? err.message : 'Unable to load delivery log.',
      });
    } finally {
      setDeliveriesLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadAll();
  }, [loadAll]);

  useEffect(() => {
    if (deliveriesOpen) {
      void loadDeliveries();
    }
  }, [deliveriesOpen, loadDeliveries]);

  const handleSaveNotifications = async () => {
    setSavingNotif(true);
    setBanner(null);
    const patch: Record<string, unknown> = {
      telegram_enabled: telegramEnabled,
      telegram_edit_interval_sec: telegramEditInterval,
      telegram_silent_updates: telegramSilentUpdates,
      telegram_ping_on_failure: telegramPingOnFailure,
      telegram_ping_on_watchdog: telegramPingOnWatchdog,
      telegram_ping_on_ready: telegramPingOnReady,
      telegram_include_hashtags: telegramIncludeHashtags,
      ntfy_enabled: ntfyEnabled,
      ntfy_url: ntfyUrl.trim(),
      discord_enabled: discordEnabled,
      webhook_enabled: webhookEnabled,
      notify_on_download: notifyOnDownload,
      notify_on_direct_play_ready: notifyOnDirectPlayReady,
      notify_on_remux_progress: notifyOnRemuxProgress,
      notify_on_remux_complete: notifyOnRemuxComplete,
      notify_on_failure: notifyOnFailure,
      notify_on_watchdog_suspend: notifyOnWatchdogSuspend,
    };

    if (telegramBotToken.trim()) patch.telegram_bot_token = telegramBotToken.trim();
    if (telegramChatId.trim()) patch.telegram_chat_id = telegramChatId.trim();
    if (ntfyTopic.trim()) patch.ntfy_topic = ntfyTopic.trim();
    if (ntfyToken.trim()) patch.ntfy_token = ntfyToken.trim();
    if (discordWebhookUrl.trim()) patch.discord_webhook_url = discordWebhookUrl.trim();
    if (statusWebhookUrl.trim()) patch.status_webhook_url = statusWebhookUrl.trim();

    try {
      const updated = await patchNotificationConfig(patch);
      hydrateConfig(updated);
      setTelegramBotToken('');
      setTelegramChatId('');
      setNtfyTopic('');
      setNtfyToken('');
      setDiscordWebhookUrl('');
      setStatusWebhookUrl('');
      setBanner({
        tone: 'ok',
        text: 'Notification channel configuration saved. Blank fields preserved existing secrets.',
      });
    } catch (err) {
      setBanner({
        tone: 'err',
        text: err instanceof Error ? err.message : 'Unable to save notification configuration.',
      });
    } finally {
      setSavingNotif(false);
    }
  };

  const handleSendTest = async () => {
    setTesting(true);
    setBanner(null);
    try {
      await triggerNotificationTest('all', true);
      setBanner({
        tone: 'ok',
        text: 'Live test card dispatched to all enabled notification channels.',
      });
      if (deliveriesOpen) await loadDeliveries();
    } catch (err) {
      setBanner({
        tone: 'err',
        text: err instanceof Error ? err.message : 'Test dispatch failed.',
      });
    } finally {
      setTesting(false);
    }
  };

  const handleSaveRemuxPolicy = async () => {
    setSavingPolicy(true);
    setBanner(null);
    try {
      await patchPipelineRuntimeSettings({
        arr_auto_remux_on_import: arrAutoRemuxOnImport,
        keep_lossless_audio_default: keepLosslessAudioDefault,
        foreign_default_audio: foreignDefaultAudio,
        always_use_staging: alwaysUseStaging,
      });
      setBanner({
        tone: 'ok',
        text: 'Persistent remux & staging policy updated.',
      });
    } catch (err) {
      setBanner({
        tone: 'err',
        text: err instanceof Error ? err.message : 'Unable to save runtime remux policy.',
      });
    } finally {
      setSavingPolicy(false);
    }
  };

  const handleConfirmClearDeliveries = async () => {
    setClearingDeliveries(true);
    setBanner(null);
    try {
      const res = await archiveAndClearQueue({
        scope: 'notification_deliveries',
        actor: 'ui:notifications',
      });
      setClearModalOpen(false);
      setArchiveRefreshSignal((n) => n + 1);
      setBanner({
        tone: 'ok',
        text: res.archive_filename
          ? `Archived ${res.cleared_count} delivery record${res.cleared_count === 1 ? '' : 's'} to ${res.archive_filename} before clearing.`
          : res.message,
      });
      if (deliveriesOpen) await loadDeliveries();
    } catch (err) {
      setBanner({
        tone: 'err',
        text: err instanceof Error ? err.message : 'Unable to archive delivery log.',
      });
    } finally {
      setClearingDeliveries(false);
    }
  };

  return (
    <div className="space-y-4">
      {/* Header + Primary Actions */}
      <div className="fluent-card p-4 space-y-4">
        <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
          <div className="space-y-1 min-w-0">
            <div className="flex items-center gap-2">
              <Bell className="h-4 w-4 text-foreground shrink-0" aria-hidden="true" />
              <h2 className="text-[16px] font-semibold text-foreground">
                Live Alerts &amp; Remux Policy
              </h2>
            </div>
            <p className="text-[12px] text-muted-foreground leading-relaxed">
              Configure Telegram live-editing status cards, ntfy, Discord, or signed webhooks.
              Leave secret inputs blank to keep stored credentials intact.
            </p>
          </div>

          <div className="flex flex-wrap items-center gap-2 shrink-0">
            <button
              type="button"
              disabled={testing || loading}
              onClick={() => void handleSendTest()}
              className="fluent-btn-secondary min-h-[40px] px-3.5 text-[12px] font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-50"
            >
              {testing ? (
                <RefreshCw className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
              ) : (
                <Send className="h-3.5 w-3.5" aria-hidden="true" />
              )}
              <span>{testing ? 'Sending…' : 'Send Live Test Card'}</span>
            </button>

            <button
              type="button"
              disabled={savingNotif || loading}
              onClick={() => void handleSaveNotifications()}
              className="fluent-btn-primary min-h-[40px] px-4 text-[12px] font-semibold cursor-pointer disabled:opacity-50"
            >
              {savingNotif ? 'Saving…' : 'Save Channels'}
            </button>
          </div>
        </div>

        {banner && (
          <div
            role={banner.tone === 'err' ? 'alert' : 'status'}
            className={cn(
              'rounded-[8px] border px-3 py-2 text-[12px]',
              banner.tone === 'err'
                ? 'border-[var(--fluent-danger)] text-[var(--fluent-danger)] bg-[var(--fluent-layer-1)]'
                : 'border-[var(--fluent-success)] text-foreground bg-[var(--fluent-layer-1)]',
            )}
          >
            {banner.text}
          </div>
        )}
      </div>

      {/* 4 Channel Cards (12-col -> 2-up on md+) */}
      <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
        {/* Telegram Live-Edit */}
        <div className="fluent-card p-4 space-y-3">
          <div className="flex items-center justify-between gap-2">
            <div>
              <h3 className="text-[14px] font-semibold text-foreground">
                Telegram (Live-Edit Card)
              </h3>
              <p className="text-[11px] text-muted-foreground">
                Updates a single message in place as download &amp; remux progress advances.
              </p>
            </div>
            <label className="inline-flex items-center gap-2 text-[12px] text-foreground cursor-pointer shrink-0">
              <input
                type="checkbox"
                checked={telegramEnabled}
                onChange={(e) => setTelegramEnabled(e.target.checked)}
                className="h-4 w-4 accent-[var(--fluent-accent)]"
              />
              <span>Enabled</span>
            </label>
          </div>

          <div className="space-y-2.5">
            <label className="block space-y-1">
              <span className="text-[11px] text-muted-foreground">
                Bot Token {cfg?.telegram_bot_token_hint ? `(Saved: ${cfg.telegram_bot_token_hint})` : ''}
              </span>
              <input
                type="password"
                value={telegramBotToken}
                onChange={(e) => setTelegramBotToken(e.target.value)}
                placeholder={
                  cfg?.telegram_bot_token_configured
                    ? 'Leave blank to keep saved bot token'
                    : 'Paste Telegram BotFather token'
                }
                autoComplete="off"
                className="fluent-input w-full min-h-[40px] px-3 text-[12px]"
              />
            </label>

            <label className="block space-y-1">
              <span className="text-[11px] text-muted-foreground">
                Chat ID {cfg?.telegram_chat_id_hint ? `(Saved: ${cfg.telegram_chat_id_hint})` : ''}
              </span>
              <input
                type="password"
                value={telegramChatId}
                onChange={(e) => setTelegramChatId(e.target.value)}
                placeholder={
                  cfg?.telegram_chat_id_configured
                    ? 'Leave blank to keep saved chat ID'
                    : 'Numeric chat or channel ID'
                }
                autoComplete="off"
                className="fluent-input w-full min-h-[40px] px-3 text-[12px]"
              />
            </label>

            <label className="block space-y-1">
              <div className="flex items-center justify-between text-[11px] text-muted-foreground">
                <span>Live-Edit Throttle Interval</span>
                <span className="font-mono tabular-nums">{telegramEditInterval}s</span>
              </div>
              <input
                type="range"
                min={4}
                max={30}
                step={1}
                value={telegramEditInterval}
                onChange={(e) => setTelegramEditInterval(Number(e.target.value))}
                className="w-full accent-[var(--fluent-accent)]"
              />
            </label>

            <div className="grid grid-cols-2 gap-2 pt-1 text-[11px]">
              <label className="flex items-center gap-2 cursor-pointer text-foreground">
                <input
                  type="checkbox"
                  checked={telegramSilentUpdates}
                  onChange={(e) => setTelegramSilentUpdates(e.target.checked)}
                  className="h-3.5 w-3.5 accent-[var(--fluent-accent)]"
                />
                <span>Silent progress</span>
              </label>
              <label className="flex items-center gap-2 cursor-pointer text-foreground">
                <input
                  type="checkbox"
                  checked={telegramPingOnReady}
                  onChange={(e) => setTelegramPingOnReady(e.target.checked)}
                  className="h-3.5 w-3.5 accent-[var(--fluent-accent)]"
                />
                <span>Ping on ready</span>
              </label>
              <label className="flex items-center gap-2 cursor-pointer text-foreground">
                <input
                  type="checkbox"
                  checked={telegramPingOnFailure}
                  onChange={(e) => setTelegramPingOnFailure(e.target.checked)}
                  className="h-3.5 w-3.5 accent-[var(--fluent-accent)]"
                />
                <span>Ping on failure</span>
              </label>
              <label className="flex items-center gap-2 cursor-pointer text-foreground">
                <input
                  type="checkbox"
                  checked={telegramIncludeHashtags}
                  onChange={(e) => setTelegramIncludeHashtags(e.target.checked)}
                  className="h-3.5 w-3.5 accent-[var(--fluent-accent)]"
                />
                <span>Include hashtags</span>
              </label>
            </div>
          </div>
        </div>

        {/* ntfy */}
        <div className="fluent-card p-4 space-y-3">
          <div className="flex items-center justify-between gap-2">
            <div>
              <h3 className="text-[14px] font-semibold text-foreground">ntfy Push</h3>
              <p className="text-[11px] text-muted-foreground">
                Lightweight self-hosted or hosted pub/sub notifications for mobile devices.
              </p>
            </div>
            <label className="inline-flex items-center gap-2 text-[12px] text-foreground cursor-pointer shrink-0">
              <input
                type="checkbox"
                checked={ntfyEnabled}
                onChange={(e) => setNtfyEnabled(e.target.checked)}
                className="h-4 w-4 accent-[var(--fluent-accent)]"
              />
              <span>Enabled</span>
            </label>
          </div>

          <div className="space-y-2.5">
            <label className="block space-y-1">
              <span className="text-[11px] text-muted-foreground">Server URL</span>
              <input
                type="url"
                value={ntfyUrl}
                onChange={(e) => setNtfyUrl(e.target.value)}
                placeholder="https://ntfy.sh"
                className="fluent-input w-full min-h-[40px] px-3 text-[12px]"
              />
            </label>

            <label className="block space-y-1">
              <span className="text-[11px] text-muted-foreground">
                Topic {cfg?.ntfy_topic_hint ? `(Saved: ${cfg.ntfy_topic_hint})` : ''}
              </span>
              <input
                type="text"
                value={ntfyTopic}
                onChange={(e) => setNtfyTopic(e.target.value)}
                placeholder={
                  cfg?.ntfy_topic_configured ? 'Leave blank to keep saved topic' : 'media-medic-alerts'
                }
                className="fluent-input w-full min-h-[40px] px-3 text-[12px]"
              />
            </label>

            <label className="block space-y-1">
              <span className="text-[11px] text-muted-foreground">
                Access Token (optional){' '}
                {cfg?.ntfy_token_hint ? `(Saved: ${cfg.ntfy_token_hint})` : ''}
              </span>
              <input
                type="password"
                value={ntfyToken}
                onChange={(e) => setNtfyToken(e.target.value)}
                placeholder="Leave blank if topic is public or already saved"
                autoComplete="off"
                className="fluent-input w-full min-h-[40px] px-3 text-[12px]"
              />
            </label>
          </div>
        </div>

        {/* Discord */}
        <div className="fluent-card p-4 space-y-3">
          <div className="flex items-center justify-between gap-2">
            <div>
              <h3 className="text-[14px] font-semibold text-foreground">Discord Webhook</h3>
              <p className="text-[11px] text-muted-foreground">
                Structured embed cards for finished remuxes and watchdog alerts.
              </p>
            </div>
            <label className="inline-flex items-center gap-2 text-[12px] text-foreground cursor-pointer shrink-0">
              <input
                type="checkbox"
                checked={discordEnabled}
                onChange={(e) => setDiscordEnabled(e.target.checked)}
                className="h-4 w-4 accent-[var(--fluent-accent)]"
              />
              <span>Enabled</span>
            </label>
          </div>

          <label className="block space-y-1">
            <span className="text-[11px] text-muted-foreground">
              Webhook URL{' '}
              {cfg?.discord_webhook_url_hint ? `(Saved: ${cfg.discord_webhook_url_hint})` : ''}
            </span>
            <input
              type="password"
              value={discordWebhookUrl}
              onChange={(e) => setDiscordWebhookUrl(e.target.value)}
              placeholder={
                cfg?.discord_configured
                  ? 'Leave blank to keep saved webhook URL'
                  : 'https://discord.com/api/webhooks/...'
              }
              autoComplete="off"
              className="fluent-input w-full min-h-[40px] px-3 text-[12px]"
            />
          </label>
        </div>

        {/* Generic Webhook */}
        <div className="fluent-card p-4 space-y-3">
          <div className="flex items-center justify-between gap-2">
            <div>
              <h3 className="text-[14px] font-semibold text-foreground">
                Generic JSON Webhook
              </h3>
              <p className="text-[11px] text-muted-foreground">
                Signed JSON POST delivery for Home Assistant, n8n, or custom automation.
              </p>
            </div>
            <label className="inline-flex items-center gap-2 text-[12px] text-foreground cursor-pointer shrink-0">
              <input
                type="checkbox"
                checked={webhookEnabled}
                onChange={(e) => setWebhookEnabled(e.target.checked)}
                className="h-4 w-4 accent-[var(--fluent-accent)]"
              />
              <span>Enabled</span>
            </label>
          </div>

          <label className="block space-y-1">
            <span className="text-[11px] text-muted-foreground">
              Endpoint URL{' '}
              {cfg?.status_webhook_url_hint ? `(Saved: ${cfg.status_webhook_url_hint})` : ''}
            </span>
            <input
              type="password"
              value={statusWebhookUrl}
              onChange={(e) => setStatusWebhookUrl(e.target.value)}
              placeholder={
                cfg?.status_webhook_url_configured
                  ? 'Leave blank to keep saved endpoint URL'
                  : 'https://hooks.example.org/media-medic'
              }
              autoComplete="off"
              className="fluent-input w-full min-h-[40px] px-3 text-[12px]"
            />
          </label>
        </div>
      </div>

      {/* Event Subscriptions */}
      <div className="fluent-card p-4 space-y-3">
        <h3 className="text-[14px] font-semibold text-foreground">Event Subscriptions</h3>
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-2.5 text-[12px]">
          {[
            {
              label: 'Download detected',
              checked: notifyOnDownload,
              set: setNotifyOnDownload,
            },
            {
              label: 'Direct-Play ready (no remux needed)',
              checked: notifyOnDirectPlayReady,
              set: setNotifyOnDirectPlayReady,
            },
            {
              label: 'Remux progress milestones',
              checked: notifyOnRemuxProgress,
              set: setNotifyOnRemuxProgress,
            },
            {
              label: 'Remux completed & Jellyfin refreshed',
              checked: notifyOnRemuxComplete,
              set: setNotifyOnRemuxComplete,
            },
            {
              label: 'Pipeline or FFmpeg failure',
              checked: notifyOnFailure,
              set: setNotifyOnFailure,
            },
            {
              label: 'Prowlarr indexer suspended',
              checked: notifyOnWatchdogSuspend,
              set: setNotifyOnWatchdogSuspend,
            },
          ].map((item) => (
            <label
              key={item.label}
              className="flex items-center gap-2.5 p-2.5 rounded-[8px] border border-border bg-[var(--fluent-layer-1)] cursor-pointer text-foreground"
            >
              <input
                type="checkbox"
                checked={item.checked}
                onChange={(e) => item.set(e.target.checked)}
                className="h-4 w-4 accent-[var(--fluent-accent)]"
              />
              <span>{item.label}</span>
            </label>
          ))}
        </div>
      </div>

      {/* Persistent Runtime Remux Policy Card */}
      <div className="fluent-card p-4 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <Sliders className="h-4 w-4 text-foreground shrink-0" aria-hidden="true" />
            <div>
              <h3 className="text-[14px] font-semibold text-foreground">
                Runtime Remux &amp; Staging Policy
              </h3>
              <p className="text-[11px] text-muted-foreground">
                Persisted in SQLite — overrides environment defaults across restarts.
              </p>
            </div>
          </div>

          <button
            type="button"
            disabled={savingPolicy || loading}
            onClick={() => void handleSaveRemuxPolicy()}
            className="fluent-btn-primary min-h-[40px] px-4 text-[12px] font-semibold cursor-pointer disabled:opacity-50"
          >
            {savingPolicy ? 'Saving…' : 'Save Policy'}
          </button>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-2 gap-3 text-[12px]">
          <label className="flex items-start gap-2.5 p-3 rounded-[8px] border border-border bg-[var(--fluent-layer-1)] cursor-pointer">
            <input
              type="checkbox"
              checked={arrAutoRemuxOnImport}
              onChange={(e) => setArrAutoRemuxOnImport(e.target.checked)}
              className="mt-0.5 h-4 w-4 accent-[var(--fluent-accent)]"
            />
            <div>
              <div className="font-medium text-foreground">Auto-remux on Radarr/Sonarr import</div>
              <div className="text-[11px] text-muted-foreground">
                Automatically queue lossless audio/container remuxes when incompatible tracks arrive.
              </div>
            </div>
          </label>

          <label className="flex items-start gap-2.5 p-3 rounded-[8px] border border-border bg-[var(--fluent-layer-1)] cursor-pointer">
            <input
              type="checkbox"
              checked={keepLosslessAudioDefault}
              onChange={(e) => setKeepLosslessAudioDefault(e.target.checked)}
              className="mt-0.5 h-4 w-4 accent-[var(--fluent-accent)]"
            />
            <div>
              <div className="font-medium text-foreground">Preserve lossless TrueHD / DTS-HD</div>
              <div className="text-[11px] text-muted-foreground">
                Keep original lossless master track alongside AC3 5.1 and AAC 2.0 stereo tracks.
              </div>
            </div>
          </label>

          <label className="flex items-start gap-2.5 p-3 rounded-[8px] border border-border bg-[var(--fluent-layer-1)] cursor-pointer">
            <input
              type="checkbox"
              checked={alwaysUseStaging}
              onChange={(e) => setAlwaysUseStaging(e.target.checked)}
              className="mt-0.5 h-4 w-4 accent-[var(--fluent-accent)]"
            />
            <div>
              <div className="font-medium text-foreground">Always remux via /staging</div>
              <div className="text-[11px] text-muted-foreground">
                Write temporary outputs and .orig rollback backups to /staging before atomic swap.
              </div>
            </div>
          </label>

          <label className="block p-3 rounded-[8px] border border-border bg-[var(--fluent-layer-1)] space-y-1.5">
            <div className="font-medium text-foreground">Default Audio for Foreign-Origin Films</div>
            <select
              value={foreignDefaultAudio}
              onChange={(e) =>
                setForeignDefaultAudio(e.target.value === 'english' ? 'english' : 'original')
              }
              className="fluent-input w-full min-h-[38px] px-2.5 text-[12px]"
            >
              <option value="original">Original Language First (Recommended)</option>
              <option value="english">English Dub First (Original Preserved)</option>
            </select>
          </label>
        </div>
      </div>

      {/* Layer 2: Expandable Delivery Log */}
      <div className="fluent-card overflow-hidden">
        <div className="px-4 py-3 flex flex-wrap items-center justify-between gap-2">
          <button
            type="button"
            onClick={() => setDeliveriesOpen((v) => !v)}
            aria-expanded={deliveriesOpen}
            className="min-h-[40px] flex items-center gap-2 text-left cursor-pointer"
          >
            <Bell className="h-4 w-4 text-muted-foreground" aria-hidden="true" />
            <span className="text-[13px] font-semibold text-foreground">
              Notification Delivery Log
            </span>
            {deliveriesOpen ? (
              <ChevronUp className="h-4 w-4 text-muted-foreground" aria-hidden="true" />
            ) : (
              <ChevronDown className="h-4 w-4 text-muted-foreground" aria-hidden="true" />
            )}
          </button>

          <button
            type="button"
            onClick={() => setClearModalOpen(true)}
            className="fluent-btn-secondary min-h-[38px] px-3 text-[12px] inline-flex items-center gap-1.5 cursor-pointer"
          >
            <Archive className="h-3.5 w-3.5" aria-hidden="true" />
            <span>Archive &amp; Clear Log</span>
          </button>
        </div>

        <AnimatePresence initial={false}>
          {deliveriesOpen && (
            <motion.div
              variants={disclosureFadeVariants}
              initial="initial"
              animate="animate"
              exit="exit"
              className="border-t border-border p-4 space-y-2.5"
            >
              {deliveriesLoading ? (
                <p className="text-[12px] text-muted-foreground">Loading deliveries…</p>
              ) : deliveries.length === 0 ? (
                <p className="text-[12px] text-muted-foreground">
                  No notification deliveries logged yet.
                </p>
              ) : (
                <div className="divide-y divide-border border border-border rounded-[8px] overflow-hidden">
                  {deliveries.map((d) => (
                    <div
                      key={d.id}
                      className="p-3 bg-[var(--fluent-layer-1)] flex flex-col sm:flex-row sm:items-center sm:justify-between gap-1.5 text-[12px]"
                    >
                      <div className="min-w-0">
                        <div className="flex flex-wrap items-center gap-2">
                          <span className="font-mono uppercase text-[11px] font-semibold text-foreground">
                            {d.channel}
                          </span>
                          <span className="text-muted-foreground">{d.event_type}</span>
                          <span
                            className={cn(
                              'text-[11px] font-medium',
                              d.status === 'sent' || d.status === 'edited'
                                ? 'text-[var(--fluent-success)]'
                                : 'text-[var(--fluent-danger)]',
                            )}
                          >
                            {d.status}
                            {d.http_status ? ` (${d.http_status})` : ''}
                          </span>
                        </div>
                        {d.payload_summary && (
                          <div className="text-[11px] text-muted-foreground truncate mt-0.5">
                            {d.payload_summary}
                          </div>
                        )}
                        {d.error_message && (
                          <div className="text-[11px] text-[var(--fluent-danger)] mt-0.5">
                            {d.error_message}
                          </div>
                        )}
                      </div>
                      <span className="text-[11px] text-muted-foreground tabular-nums shrink-0">
                        {formatStamp(d.created_at)}
                      </span>
                    </div>
                  ))}
                </div>
              )}
            </motion.div>
          )}
        </AnimatePresence>
      </div>

      {/* Saved Archive Logs for Delivery Log */}
      <ArchiveLogsDrawer
        scope="notification_deliveries"
        refreshSignal={archiveRefreshSignal}
        title="Saved Notification Log Archives"
      />

      <ArchiveConfirmModal
        open={clearModalOpen}
        title="Archive & Clear Delivery Log?"
        description="All notification delivery records will be written to a redacted JSON archive in /data/logs/archives before clearing the log table."
        confirmLabel={clearingDeliveries ? 'Archiving…' : 'Archive & Clear'}
        busy={clearingDeliveries}
        onConfirm={() => void handleConfirmClearDeliveries()}
        onCancel={() => setClearModalOpen(false)}
      />
    </div>
  );
}
