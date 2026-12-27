import {
  Check,
  CheckCircle2,
  ChevronDown,
  ChevronUp,
  Copy,
  Download,
  FolderCheck,
  RefreshCw,
  Save,
  ShieldAlert,
  ShieldCheck,
  Terminal,
  Wand2,
} from 'lucide-react';
import {AnimatePresence, motion} from 'motion/react';
import {useCallback, useEffect, useState} from 'react';
import {disclosureFadeVariants} from '../../lib/motion';
import {
  fetchFullRuntimeSettings,
  fetchPortableHookScript,
  fetchStackAudit,
  getPortableHookDownloadUrl,
  patchPipelineRuntimeSettings,
  runStackProvision,
  testStackPathMap,
  type PathMapTestResponse,
  type PipelineRuntimeSettings,
  type PortableHookScriptResponse,
  type StackAuditResponse,
  type StackProvisionResponse,
} from '../../lib/pipelineApi';
import {cn} from '../../lib/utils';
import {FluentStatusBadge, FluentToggleSwitch} from '../FluentControls';
import {ArchiveConfirmModal} from './ArchiveLogsDrawer';

export interface SetupWizardProps {
  onStackChanged: () => void;
  onNotify: (message: string, tone?: 'success' | 'danger' | 'info') => void;
}

const DOCKER_DNS_PRESETS = {
  public_media_medic_url: 'http://media-medic:3090',
  jellyfin_url: 'http://jellyfin:8096',
  sonarr_url: 'http://sonarr:8989',
  radarr_url: 'http://radarr:7878',
  prowlarr_url: 'http://prowlarr:9696',
  sabnzbd_url: 'http://sabnzbd:8080',
  qbit_url: 'http://rdtclient:6500',
};

export function SetupWizard({onStackChanged, onNotify}: SetupWizardProps) {
  const [settings, setSettings] = useState<PipelineRuntimeSettings | null>(null);
  const [audit, setAudit] = useState<StackAuditResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);

  // Editable connector form fields (blank secret inputs preserve stored secrets on server)
  const [form, setForm] = useState({
    public_media_medic_url: '',
    arr_path_maps_raw: '',
    jellyfin_url: '',
    jellyfin_api_key: '',
    sonarr_url: '',
    sonarr_api_key: '',
    radarr_url: '',
    radarr_api_key: '',
    prowlarr_url: '',
    prowlarr_api_key: '',
    sabnzbd_url: '',
    sabnzbd_api_key: '',
    qbit_url: '',
    qbit_username: '',
    qbit_password: '',
    arr_webhook_secret: '',
  });

  // Path-Map Tester state
  const [samplePath, setSamplePath] = useState('/data/Movies/Example Film (2024)/Example.mkv');
  const [sampleLibrary, setSampleLibrary] = useState<'movies' | 'tv'>('movies');
  const [testingPath, setTestingPath] = useState(false);
  const [pathResult, setPathResult] = useState<PathMapTestResponse | null>(null);

  // Auto-Wire Provision state
  const [enforceGatekeeper, setEnforceGatekeeper] = useState(true);
  const [enforceWebhooks, setEnforceWebhooks] = useState(true);
  const [normalizeSeasons, setNormalizeSeasons] = useState(false);
  const [previewing, setPreviewing] = useState(false);
  const [applying, setApplying] = useState(false);
  const [provisionDiff, setProvisionDiff] = useState<StackProvisionResponse | null>(null);
  const [confirmApplyOpen, setConfirmApplyOpen] = useState(false);

  // Layer 2 Optional Hook Scripts Drawer
  const [hooksOpen, setHooksOpen] = useState(false);
  const [hookClient, setHookClient] = useState<'sabnzbd' | 'rdtclient'>('sabnzbd');
  const [hookBundle, setHookBundle] = useState<PortableHookScriptResponse | null>(null);
  const [loadingHook, setLoadingHook] = useState(false);
  const [copiedHook, setCopiedHook] = useState(false);

  const loadAll = useCallback(async () => {
    setLoading(true);
    try {
      const [rt, auditRes] = await Promise.all([
        fetchFullRuntimeSettings().catch(() => null),
        fetchStackAudit().catch(() => null),
      ]);
      if (rt) {
        setSettings(rt);
        setForm((prev) => ({
          ...prev,
          public_media_medic_url: String(rt.public_media_medic_url || ''),
          arr_path_maps_raw: String(rt.arr_path_maps_raw || ''),
          jellyfin_url: String(rt.jellyfin_url || ''),
          sonarr_url: String(rt.sonarr_url || ''),
          radarr_url: String(rt.radarr_url || ''),
          prowlarr_url: String(rt.prowlarr_url || ''),
          sabnzbd_url: String(rt.sabnzbd_url || ''),
          qbit_url: String(rt.qbit_url || ''),
          qbit_username: String(rt.qbit_username || ''),
        }));
      }
      if (auditRes) setAudit(auditRes);
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadAll();
  }, [loadAll]);

  useEffect(() => {
    if (!hooksOpen) return;
    setLoadingHook(true);
    void fetchPortableHookScript(hookClient)
      .then(setHookBundle)
      .catch(() => setHookBundle(null))
      .finally(() => setLoadingHook(false));
  }, [hooksOpen, hookClient]);

  const applyDockerPresets = () => {
    setForm((prev) => ({
      ...prev,
      ...DOCKER_DNS_PRESETS,
    }));
    onNotify('Filled standard Docker DNS URLs (click Save Connectors to persist)', 'info');
  };

  const handleSaveConnectors = async () => {
    setSaving(true);
    try {
      const patch: Record<string, unknown> = {
        public_media_medic_url: form.public_media_medic_url.trim(),
        arr_path_maps_raw: form.arr_path_maps_raw.trim(),
        jellyfin_url: form.jellyfin_url.trim(),
        sonarr_url: form.sonarr_url.trim(),
        radarr_url: form.radarr_url.trim(),
        prowlarr_url: form.prowlarr_url.trim(),
        sabnzbd_url: form.sabnzbd_url.trim(),
        qbit_url: form.qbit_url.trim(),
        qbit_username: form.qbit_username.trim(),
      };
      // Only send non-empty secret inputs so untouched masked keys stay intact
      if (form.jellyfin_api_key.trim()) patch.jellyfin_api_key = form.jellyfin_api_key.trim();
      if (form.sonarr_api_key.trim()) patch.sonarr_api_key = form.sonarr_api_key.trim();
      if (form.radarr_api_key.trim()) patch.radarr_api_key = form.radarr_api_key.trim();
      if (form.prowlarr_api_key.trim()) patch.prowlarr_api_key = form.prowlarr_api_key.trim();
      if (form.sabnzbd_api_key.trim()) patch.sabnzbd_api_key = form.sabnzbd_api_key.trim();
      if (form.qbit_password.trim()) patch.qbit_password = form.qbit_password.trim();
      if (form.arr_webhook_secret.trim()) patch.arr_webhook_secret = form.arr_webhook_secret.trim();

      const updated = await patchPipelineRuntimeSettings(patch);
      setSettings(updated);
      setForm((prev) => ({
        ...prev,
        jellyfin_api_key: '',
        sonarr_api_key: '',
        radarr_api_key: '',
        prowlarr_api_key: '',
        sabnzbd_api_key: '',
        qbit_password: '',
        arr_webhook_secret: '',
      }));
      const freshAudit = await fetchStackAudit().catch(() => null);
      if (freshAudit) setAudit(freshAudit);
      onStackChanged();
      onNotify('Stack connector settings saved cleanly', 'success');
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Unable to save connector settings', 'danger');
    } finally {
      setSaving(false);
    }
  };

  const handleTestPathMap = async () => {
    if (!samplePath.trim()) return;
    setTestingPath(true);
    try {
      const res = await testStackPathMap({
        path: samplePath.trim(),
        library_type: sampleLibrary,
      });
      setPathResult(res);
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Path translation test failed', 'danger');
    } finally {
      setTestingPath(false);
    }
  };

  const handlePreviewProvision = async () => {
    setPreviewing(true);
    try {
      const res = await runStackProvision({
        dry_run: true,
        enforce_gatekeeper: enforceGatekeeper,
        enforce_webhooks: enforceWebhooks,
        normalize_sonarr_seasons: normalizeSeasons,
        actor: 'setup-wizard',
      });
      setProvisionDiff(res);
      onNotify(
        `Dry-run preview ready: ${res.actions.length} planned action${res.actions.length === 1 ? '' : 's'}`,
        'info',
      );
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Auto-wire preview failed', 'danger');
    } finally {
      setPreviewing(false);
    }
  };

  const handleApplyProvision = async () => {
    setApplying(true);
    try {
      const res = await runStackProvision({
        dry_run: false,
        enforce_gatekeeper: enforceGatekeeper,
        enforce_webhooks: enforceWebhooks,
        normalize_sonarr_seasons: normalizeSeasons,
        actor: 'setup-wizard',
      });
      setProvisionDiff(res);
      setConfirmApplyOpen(false);
      const freshAudit = await fetchStackAudit().catch(() => null);
      if (freshAudit) setAudit(freshAudit);
      onStackChanged();
      onNotify('Auto-wire applied across configured *Arr services', 'success');
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Auto-wire apply failed', 'danger');
    } finally {
      setApplying(false);
    }
  };

  const copyHookScript = async () => {
    if (!hookBundle?.script) return;
    try {
      await navigator.clipboard.writeText(hookBundle.script);
      setCopiedHook(true);
      window.setTimeout(() => setCopiedHook(false), 1600);
    } catch {
      onNotify('Copy failed; use Download Script instead', 'info');
    }
  };

  const svcStatus = (key: string) => audit?.services?.[key]?.status || 'unconfigured';
  const svcTone = (key: string): 'success' | 'danger' | 'neutral' => {
    const st = svcStatus(key);
    if (st === 'connected') return 'success';
    if (st === 'unreachable' || st === 'unauthorized') return 'danger';
    return 'neutral';
  };

  return (
    <div className="space-y-5">
      {/* Step 1: 12-Column Network-Agnostic Connector Grid */}
      <div className="fluent-card overflow-hidden">
        <div className="px-4 py-3 border-b border-border flex flex-wrap items-center justify-between gap-2.5">
          <div>
            <h2 className="text-[14px] font-semibold text-foreground">
              1. Service Connectors &amp; Credentials
            </h2>
            <p className="text-[12px] text-muted-foreground">
              Use Docker DNS names or custom LAN, Tailscale, or HTTPS URLs. Leave secret fields blank to keep stored keys.
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <button
              type="button"
              onClick={applyDockerPresets}
              className="fluent-btn-secondary min-h-[38px] px-3 text-[12px] font-medium cursor-pointer whitespace-nowrap"
            >
              Docker DNS Presets
            </button>
            <button
              type="button"
              disabled={saving || loading}
              onClick={() => void handleSaveConnectors()}
              className="fluent-btn-primary min-h-[38px] px-3.5 text-[12px] inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-50 whitespace-nowrap"
            >
              <Save className="h-3.5 w-3.5" aria-hidden="true" />
              <span>{saving ? 'Saving…' : 'Save Connectors'}</span>
            </button>
          </div>
        </div>

        <div className="p-4 grid grid-cols-1 md:grid-cols-12 gap-4">
          {/* Public Media Medic URL & Webhook Secret */}
          <div className="md:col-span-6 space-y-1.5">
            <label htmlFor="mm-public-url" className="text-[12px] font-medium text-foreground">
              Media Medic Reachable URL
            </label>
            <input
              id="mm-public-url"
              type="url"
              value={form.public_media_medic_url}
              onChange={(e) => setForm((f) => ({...f, public_media_medic_url: e.target.value}))}
              placeholder="http://media-medic:3090"
              className="fluent-input w-full min-h-[40px] px-3 text-[12.5px] font-mono"
            />
          </div>

          <div className="md:col-span-6 space-y-1.5">
            <label htmlFor="mm-webhook-secret" className="text-[12px] font-medium text-foreground">
              Shared Webhook Secret (Optional){' '}
              {settings?.arr_webhook_secret_configured && (
                <span className="text-muted-foreground font-mono text-[11px]">
                  ({settings.arr_webhook_secret_hint || 'configured'})
                </span>
              )}
            </label>
            <input
              id="mm-webhook-secret"
              type="password"
              autoComplete="new-password"
              value={form.arr_webhook_secret}
              onChange={(e) => setForm((f) => ({...f, arr_webhook_secret: e.target.value}))}
              placeholder={
                settings?.arr_webhook_secret_configured
                  ? 'Leave blank to keep existing secret'
                  : 'Optional X-Media-Medic-Secret header'
              }
              className="fluent-input w-full min-h-[40px] px-3 text-[12.5px]"
            />
          </div>

          {/* Service rows */}
          {(
            [
              {
                key: 'jellyfin',
                label: 'Jellyfin',
                urlField: 'jellyfin_url' as const,
                keyField: 'jellyfin_api_key' as const,
                placeholder: 'http://jellyfin:8096',
                configured: settings?.jellyfin_api_key_configured,
                hint: settings?.jellyfin_api_key_hint,
              },
              {
                key: 'sonarr',
                label: 'Sonarr',
                urlField: 'sonarr_url' as const,
                keyField: 'sonarr_api_key' as const,
                placeholder: 'http://sonarr:8989',
                configured: settings?.sonarr_api_key_configured,
                hint: settings?.sonarr_api_key_hint,
              },
              {
                key: 'radarr',
                label: 'Radarr',
                urlField: 'radarr_url' as const,
                keyField: 'radarr_api_key' as const,
                placeholder: 'http://radarr:7878',
                configured: settings?.radarr_api_key_configured,
                hint: settings?.radarr_api_key_hint,
              },
              {
                key: 'prowlarr',
                label: 'Prowlarr',
                urlField: 'prowlarr_url' as const,
                keyField: 'prowlarr_api_key' as const,
                placeholder: 'http://prowlarr:9696',
                configured: settings?.prowlarr_api_key_configured,
                hint: settings?.prowlarr_api_key_hint,
              },
              {
                key: 'sabnzbd',
                label: 'SABnzbd',
                urlField: 'sabnzbd_url' as const,
                keyField: 'sabnzbd_api_key' as const,
                placeholder: 'http://sabnzbd:8080',
                configured: settings?.sabnzbd_api_key_configured,
                hint: settings?.sabnzbd_api_key_hint,
              },
            ] as const
          ).map((svc) => (
            <div
              key={svc.key}
              className="md:col-span-6 p-3 rounded-[8px] border border-border bg-[var(--fluent-canvas)]/35 space-y-2.5"
            >
              <div className="flex items-center justify-between gap-2">
                <span className="text-[13px] font-semibold text-foreground">{svc.label}</span>
                <FluentStatusBadge tone={svcTone(svc.key)}>{svcStatus(svc.key)}</FluentStatusBadge>
              </div>
              <input
                type="url"
                aria-label={`${svc.label} URL`}
                value={form[svc.urlField]}
                onChange={(e) => setForm((f) => ({...f, [svc.urlField]: e.target.value}))}
                placeholder={svc.placeholder}
                className="fluent-input w-full min-h-[40px] px-3 text-[12px] font-mono"
              />
              <input
                type="password"
                autoComplete="new-password"
                aria-label={`${svc.label} API Key`}
                value={form[svc.keyField]}
                onChange={(e) => setForm((f) => ({...f, [svc.keyField]: e.target.value}))}
                placeholder={
                  svc.configured
                    ? `API key configured (${svc.hint || '****'}) — leave blank to keep`
                    : `${svc.label} API key`
                }
                className="fluent-input w-full min-h-[40px] px-3 text-[12px]"
              />
            </div>
          ))}

          {/* RDT-Client / qBittorrent */}
          <div className="md:col-span-6 p-3 rounded-[8px] border border-border bg-[var(--fluent-canvas)]/35 space-y-2.5">
            <div className="flex items-center justify-between gap-2">
              <span className="text-[13px] font-semibold text-foreground">
                RDT-Client / qBittorrent
              </span>
              <FluentStatusBadge tone={svcTone('qbit')}>{svcStatus('qbit')}</FluentStatusBadge>
            </div>
            <input
              type="url"
              aria-label="qBittorrent or RDT-Client URL"
              value={form.qbit_url}
              onChange={(e) => setForm((f) => ({...f, qbit_url: e.target.value}))}
              placeholder="http://rdtclient:6500"
              className="fluent-input w-full min-h-[40px] px-3 text-[12px] font-mono"
            />
            <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
              <input
                type="text"
                aria-label="qBittorrent username"
                value={form.qbit_username}
                onChange={(e) => setForm((f) => ({...f, qbit_username: e.target.value}))}
                placeholder="Username (optional)"
                className="fluent-input w-full min-h-[40px] px-3 text-[12px]"
              />
              <input
                type="password"
                autoComplete="new-password"
                aria-label="qBittorrent password"
                value={form.qbit_password}
                onChange={(e) => setForm((f) => ({...f, qbit_password: e.target.value}))}
                placeholder={
                  settings?.qbit_password_configured ? 'Password saved' : 'Password (optional)'
                }
                className="fluent-input w-full min-h-[40px] px-3 text-[12px]"
              />
            </div>
          </div>
        </div>
      </div>

      {/* Step 2: Interactive Path-Map Tester */}
      <div className="fluent-card p-4 space-y-3.5">
        <div className="flex items-center gap-2">
          <FolderCheck className="h-4 w-4 text-[var(--fluent-accent)]" aria-hidden="true" />
          <div>
            <h2 className="text-[14px] font-semibold text-foreground">
              2. Interactive Path-Map Tester
            </h2>
            <p className="text-[12px] text-muted-foreground">
              Verify how Sonarr or Radarr container paths translate into Media Medic mount paths and test writability live.
            </p>
          </div>
        </div>

        <div className="space-y-1.5">
          <label htmlFor="mm-path-maps" className="text-[12px] font-medium text-foreground">
            ARR_PATH_MAPS Rules
          </label>
          <input
            id="mm-path-maps"
            type="text"
            value={form.arr_path_maps_raw}
            onChange={(e) => setForm((f) => ({...f, arr_path_maps_raw: e.target.value}))}
            placeholder="/data/Movies=/media/movies,/data/TV=/media/tv"
            className="fluent-input w-full min-h-[40px] px-3 text-[12px] font-mono"
          />
        </div>

        <div className="grid grid-cols-1 md:grid-cols-12 gap-2.5">
          <input
            type="text"
            aria-label="Sample Sonarr or Radarr path"
            value={samplePath}
            onChange={(e) => setSamplePath(e.target.value)}
            placeholder="/data/Movies/Title (2024)/Title.mkv"
            className="fluent-input md:col-span-7 min-h-[40px] px-3 text-[12px] font-mono"
          />
          <select
            aria-label="Sample library type"
            value={sampleLibrary}
            onChange={(e) => setSampleLibrary(e.target.value as 'movies' | 'tv')}
            className="fluent-input md:col-span-2 min-h-[40px] px-2.5 text-[12px]"
          >
            <option value="movies">Movies</option>
            <option value="tv">TV</option>
          </select>
          <button
            type="button"
            disabled={testingPath}
            onClick={() => void handleTestPathMap()}
            className="fluent-btn-secondary md:col-span-3 min-h-[40px] px-3 text-[12px] font-medium cursor-pointer disabled:opacity-50"
          >
            {testingPath ? 'Testing…' : 'Verify Translation'}
          </button>
        </div>

        {pathResult && (
          <div className="p-3 rounded-[8px] border border-border bg-[var(--fluent-canvas)]/40 space-y-1.5 text-[12px]">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <span className="text-muted-foreground">Translated Path</span>
              <FluentStatusBadge tone={pathResult.matched ? 'success' : 'warning'}>
                {pathResult.matched ? 'Matched' : 'Unmapped'}
              </FluentStatusBadge>
            </div>
            <div className="font-mono text-[12px] text-foreground break-all">
              {pathResult.translated_path}
            </div>
            <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px] text-muted-foreground">
              <span>Exists: {pathResult.exists ? 'Yes' : 'No'}</span>
              <span aria-hidden="true">·</span>
              <span>Writable: {pathResult.writable ? 'Yes' : 'No'}</span>
              {pathResult.matched_rule && (
                <>
                  <span aria-hidden="true">·</span>
                  <span className="font-mono">Rule: {pathResult.matched_rule}</span>
                </>
              )}
            </div>
          </div>
        )}
      </div>

      {/* Step 3: Auto-Wire Pipeline Preview & Apply */}
      <div className="fluent-card p-4 space-y-4">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div className="flex items-start gap-2">
            {audit?.gatekeeper_compliant ? (
              <ShieldCheck
                className="h-4 w-4 text-[var(--fluent-success)] mt-0.5 shrink-0"
                aria-hidden="true"
              />
            ) : (
              <ShieldAlert
                className="h-4 w-4 text-[var(--fluent-warning)] mt-0.5 shrink-0"
                aria-hidden="true"
              />
            )}
            <div>
              <h2 className="text-[14px] font-semibold text-foreground">
                3. Auto-Wire Stack &amp; Jellyfin Gatekeeper
              </h2>
              <p className="text-[12px] text-muted-foreground">
                Previews exact changes via dry-run first before mutating Sonarr or Radarr connections.
              </p>
            </div>
          </div>

          <button
            type="button"
            onClick={() => void loadAll()}
            className="fluent-btn-secondary min-h-[36px] px-3 text-[12px] inline-flex items-center gap-1.5 cursor-pointer"
          >
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            <span>Re-Audit</span>
          </button>
        </div>

        <div className="space-y-3 border-t border-border pt-3">
          <FluentToggleSwitch
            checked={enforceWebhooks}
            onChange={setEnforceWebhooks}
            label="Ensure Media Medic Webhooks"
            description="Registers On Download and On Upgrade webhooks pointing at Media Medic."
          />
          <FluentToggleSwitch
            checked={enforceGatekeeper}
            onChange={setEnforceGatekeeper}
            label="Enforce Jellyfin Connect Gatekeeper"
            description="Sets onDownload=False and onUpgrade=False on Sonarr/Radarr Jellyfin Connect so intermediate downloads are never indexed early."
          />
          <FluentToggleSwitch
            checked={normalizeSeasons}
            onChange={setNormalizeSeasons}
            label="Normalize Sonarr Season Folder Format"
            description="Ensures Season {season:00} zero-padded folders for consistent Roku/Jellyfin sorting."
          />
        </div>

        <div className="flex flex-wrap items-center gap-2.5 pt-1">
          <button
            type="button"
            disabled={previewing}
            onClick={() => void handlePreviewProvision()}
            className="fluent-btn-secondary min-h-[40px] px-4 text-[12px] font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-50"
          >
            <Wand2 className="h-3.5 w-3.5" aria-hidden="true" />
            <span>{previewing ? 'Computing Dry-Run…' : 'Preview Dry-Run Diff'}</span>
          </button>

          <button
            type="button"
            disabled={applying || !provisionDiff || provisionDiff.actions.length === 0}
            onClick={() => setConfirmApplyOpen(true)}
            className="fluent-btn-primary min-h-[40px] px-4 text-[12px] inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-45"
          >
            <CheckCircle2 className="h-3.5 w-3.5" aria-hidden="true" />
            <span>{applying ? 'Applying…' : 'Apply Planned Changes'}</span>
          </button>
        </div>

        {provisionDiff && (
          <div className="border border-border rounded-[8px] overflow-hidden">
            <div className="px-3.5 py-2 border-b border-border bg-[var(--fluent-canvas)]/45 flex items-center justify-between text-[11.5px]">
              <span className="font-medium text-foreground">
                {provisionDiff.dry_run ? 'Dry-Run Diff (No Mutations Sent)' : 'Applied Provision Summary'}
              </span>
              <span className="tabular-nums text-muted-foreground">
                {provisionDiff.actions.length} change{provisionDiff.actions.length === 1 ? '' : 's'}
              </span>
            </div>
            {provisionDiff.actions.length === 0 ? (
              <div className="p-4 text-[12px] text-[var(--fluent-success)]">
                Stack is already compliant—no mutations required.
              </div>
            ) : (
              <div className="divide-y divide-border">
                {provisionDiff.actions.map((act, idx) => (
                  <div
                    key={`${act.service}-${act.action}-${idx}`}
                    className="p-3 flex flex-col sm:flex-row sm:items-center justify-between gap-2 text-[12px]"
                  >
                    <div className="space-y-0.5 min-w-0">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="font-semibold text-foreground capitalize">
                          {act.service}
                        </span>
                        <span aria-hidden="true" className="text-muted-foreground">
                          ·
                        </span>
                        <span className="text-foreground">{act.target}</span>
                        <span className="font-mono text-[11px] text-muted-foreground">
                          ({act.action})
                        </span>
                      </div>
                      <div className="font-mono text-[11px] text-muted-foreground break-all">
                        {JSON.stringify(act.changes)}
                      </div>
                    </div>
                    <FluentStatusBadge tone={act.applied ? 'success' : 'info'}>
                      {act.status}
                    </FluentStatusBadge>
                  </div>
                ))}
              </div>
            )}
          </div>
        )}
      </div>

      {/* Layer 2 Optional Portable Hook Script Drawer */}
      <div className="fluent-card overflow-hidden">
        <button
          type="button"
          onClick={() => setHooksOpen((v) => !v)}
          aria-expanded={hooksOpen}
          className="w-full min-h-[44px] px-4 py-3 flex items-center justify-between gap-3 text-left hover:bg-[var(--fluent-layer-1-hover)] transition-colors cursor-pointer"
        >
          <div className="flex items-center gap-2.5 min-w-0">
            <Terminal className="h-4 w-4 text-muted-foreground shrink-0" aria-hidden="true" />
            <div className="min-w-0">
              <div className="text-[13px] font-semibold text-foreground">
                Optional Portable Download Hook Scripts
              </div>
              <div className="text-[11px] text-muted-foreground truncate">
                Built-in polling works automatically; export zero-secret SABnzbd or RDT-Client scripts for instant sub-second push triggers.
              </div>
            </div>
          </div>
          {hooksOpen ? (
            <ChevronUp className="h-4 w-4 text-muted-foreground shrink-0" aria-hidden="true" />
          ) : (
            <ChevronDown className="h-4 w-4 text-muted-foreground shrink-0" aria-hidden="true" />
          )}
        </button>

        <AnimatePresence initial={false}>
          {hooksOpen && (
            <motion.div
              variants={disclosureFadeVariants}
              initial="initial"
              animate="animate"
              exit="exit"
              className="border-t border-border p-4 space-y-3"
            >
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-1 p-1 rounded-[8px] border border-border bg-[var(--fluent-layer-1)]">
                  {(['sabnzbd', 'rdtclient'] as const).map((client) => (
                    <button
                      key={client}
                      type="button"
                      onClick={() => setHookClient(client)}
                      className={cn(
                        'min-h-[34px] px-3 rounded-[6px] text-[12px] font-medium cursor-pointer transition-colors',
                        hookClient === client
                          ? 'bg-[var(--fluent-layer-1-hover)] text-foreground border border-[var(--fluent-border-strong)]'
                          : 'text-muted-foreground hover:text-foreground',
                      )}
                    >
                      {client === 'sabnzbd' ? 'SABnzbd' : 'RDT-Client / qBit'}
                    </button>
                  ))}
                </div>

                <div className="flex items-center gap-2">
                  <button
                    type="button"
                    disabled={!hookBundle?.script}
                    onClick={() => void copyHookScript()}
                    className="fluent-btn-secondary min-h-[36px] px-3 text-[12px] inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-45"
                  >
                    {copiedHook ? (
                      <Check className="h-3.5 w-3.5 text-[var(--fluent-success)]" aria-hidden="true" />
                    ) : (
                      <Copy className="h-3.5 w-3.5" aria-hidden="true" />
                    )}
                    <span>{copiedHook ? 'Copied' : 'Copy'}</span>
                  </button>
                  <a
                    href={getPortableHookDownloadUrl(hookClient)}
                    download={hookBundle?.filename || `${hookClient}_hook.sh`}
                    className="fluent-btn-secondary min-h-[36px] px-3 text-[12px] inline-flex items-center gap-1.5 cursor-pointer"
                  >
                    <Download className="h-3.5 w-3.5" aria-hidden="true" />
                    <span>Download</span>
                  </a>
                </div>
              </div>

              {loadingHook ? (
                <p className="text-[12px] text-muted-foreground">Generating portable script…</p>
              ) : hookBundle ? (
                <pre className="text-[11.5px] font-mono text-foreground-secondary bg-[var(--fluent-canvas)] border border-border rounded-[8px] p-3 overflow-x-auto">
                  {hookBundle.script}
                </pre>
              ) : (
                <p className="text-[12px] text-muted-foreground">Unable to load hook script.</p>
              )}
            </motion.div>
          )}
        </AnimatePresence>
      </div>

      {/* Restrained Frosted-Scrim Confirmation Dialog for External Stack Mutations */}
      <ArchiveConfirmModal
        open={confirmApplyOpen}
        title="Apply Auto-Wire changes to Sonarr & Radarr?"
        description={`Media Medic will apply ${provisionDiff?.actions.length ?? 0} planned connection change(s) to enforce Media Medic webhooks and Jellyfin Gatekeeper rules. Every change is logged to SQLite history.`}
        confirmLabel={applying ? 'Applying…' : 'Confirm & Apply'}
        busy={applying}
        onConfirm={() => void handleApplyProvision()}
        onCancel={() => setConfirmApplyOpen(false)}
      />
    </div>
  );
}
