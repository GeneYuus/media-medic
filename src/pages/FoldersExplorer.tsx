import {ChevronDown, ChevronRight, Play, RefreshCw, Search} from 'lucide-react';
import {useMemo, useState} from 'react';
import {BulkActionBar, FluentCheckbox} from '../components/BulkActionBar';
import {useActivity} from '../context/ActivityContext';
import {useMultiSelect} from '../hooks/useMultiSelect';
import {
  applyMusicFindings,
  fetchMusicAuditFindings,
  type FolderRole,
  type FolderRoleFilter,
  type MusicFolderRecord,
  type MusicFoldersResponse,
  type MusicScanResponse,
  type SystemInfoResponse,
} from '../lib/api';
import {cn} from '../lib/utils';

interface FoldersExplorerProps {
  systemInfo: SystemInfoResponse | null;
  foldersResponse: MusicFoldersResponse | null;
  lastScan: MusicScanResponse | null;
  roleFilter: FolderRoleFilter;
  onRoleFilterChange: (role: FolderRoleFilter) => void;
  searchQuery: string;
  onSearchChange: (q: string) => void;
  loading: boolean;
  scanning: boolean;
  onTriggerScan: () => void;
  onFindingsApplied?: () => void;
}

const ROLE_LABELS: Record<FolderRole, string> = {
  ROOT_CONTAINER: 'Root',
  ARTIST_CONTAINER: 'Artist Container',
  BOX_SET_ROOT: 'Box Set',
  DISC_SUBFOLDER: 'Disc Subfolder',
  ALBUM_ROOT: 'Album Root',
  DUMP_OR_SINGLES_CONTAINER: 'Dump / Singles',
};

const ROLE_FILTERS: Array<{value: FolderRoleFilter; label: string}> = [
  {value: 'ALL', label: 'All Folders'},
  {value: 'BOX_SET_ROOT', label: 'Box Sets'},
  {value: 'ALBUM_ROOT', label: 'Album Roots'},
  {value: 'DISC_SUBFOLDER', label: 'Disc Subfolders'},
  {value: 'ARTIST_CONTAINER', label: 'Artist Containers'},
  {value: 'DUMP_OR_SINGLES_CONTAINER', label: 'Dump / Singles'},
];

function formatGb(val: number | null | undefined): string {
  if (val === null || val === undefined) return 'Unmounted';
  return `${val.toLocaleString(undefined, {minimumFractionDigits: 1, maximumFractionDigits: 1})} GB`;
}

function formatCohesionLabel(status: string): {label: string; toneClass: string} {
  if (status === 'cohesive') {
    return {label: 'Cohesive', toneClass: 'text-success'};
  }
  if (status === 'split_risk') {
    return {label: 'Tag Split Risk', toneClass: 'text-warning'};
  }
  if (status === 'empty') {
    return {label: 'Empty', toneClass: 'text-muted-foreground'};
  }
  return {label: 'Container', toneClass: 'text-muted-foreground'};
}

export function FoldersExplorer({
  systemInfo,
  foldersResponse,
  lastScan,
  roleFilter,
  onRoleFilterChange,
  searchQuery,
  onSearchChange,
  loading,
  scanning,
  onTriggerScan,
  onFindingsApplied,
}: FoldersExplorerProps) {
  const {startActivity, completeActivity, failActivity, pushNotice} = useActivity();
  const [expandedPaths, setExpandedPaths] = useState(() => new Set<string>());
  const [applyingFolders, setApplyingFolders] = useState(false);

  const items = foldersResponse?.items ?? [];
  const roleCounts = foldersResponse?.role_counts ?? {};
  const musicRootInfo = systemInfo?.roots.music;

  const selectableFolderPaths = useMemo(
    () => items.filter((f) => f.total_track_count > 0).map((f) => f.rel_path),
    [items],
  );
  const selection = useMultiSelect(selectableFolderPaths);

  const childrenByParent = useMemo(() => {
    const map = new Map<string, MusicFolderRecord[]>();
    for (const f of items) {
      if (!f.parent_rel_path) continue;
      const list = map.get(f.parent_rel_path) ?? [];
      list.push(f);
      map.set(f.parent_rel_path, list);
    }
    return map;
  }, [items]);

  const totalFoldersCount = useMemo(
    () => Object.values(roleCounts).reduce((sum, n) => sum + n, 0),
    [roleCounts],
  );

  const totalAppleDouble = useMemo(
    () => items.reduce((sum, f) => sum + f.appledouble_count, 0),
    [items],
  );

  const toggleExpand = (relPath: string) => {
    setExpandedPaths((prev) => {
      const next = new Set(prev);
      if (next.has(relPath)) next.delete(relPath);
      else next.add(relPath);
      return next;
    });
  };

  const handleApplySelectedFolders = async () => {
    const selectedPaths = Array.from(selection.selectedIds);
    if (selectedPaths.length === 0 || applyingFolders) return;
    setApplyingFolders(true);
    const actId = startActivity({
      kind: 'bulk_op',
      label: `Apply Folder Findings (${selectedPaths.length})`,
      stage: 'Matching',
      percent: null,
    });
    try {
      const matchingIds: number[] = [];
      const firstPage = await fetchMusicAuditFindings({status: 'open', page: 1, pageSize: 100});
      const allFindings = [...firstPage.items];
      const totalPages = Math.min(10, Math.max(1, firstPage.total_pages));
      for (let p = 2; p <= totalPages; p += 1) {
        const nextPage = await fetchMusicAuditFindings({status: 'open', page: p, pageSize: 100});
        allFindings.push(...nextPage.items);
      }

      for (const f of allFindings) {
        const diff = f.proposed_diff || {};
        const action = typeof diff.action === 'string' ? diff.action.toLowerCase() : '';
        const isWritable =
          typeof f.tag_writable === 'boolean'
            ? f.tag_writable
            : action !== 'safe_cleanup_confirmation' &&
              action !== 'manual_inspection' &&
              f.detector_code !== 'APPLEDOUBLE_OR_CORRUPT' &&
              !(f.detector_code === 'CROSS_FOLDER_ALBUM_SPLIT' && diff.relocate_files !== true);
        if (!isWritable) continue;

        const fPath = (f.folder_rel_path || '').toLowerCase();
        if (!fPath) continue;
        const matched = selectedPaths.some((sel) => {
          const s = sel.toLowerCase();
          return fPath === s || fPath.startsWith(`${s}/`) || s.startsWith(`${fPath}/`);
        });
        if (matched) matchingIds.push(f.id);
      }

      if (matchingIds.length === 0) {
        completeActivity(actId, 'No tag-writable findings in selected folders', 'Clean');
        selection.clear();
        return;
      }

      const res = await applyMusicFindings({
        finding_ids: matchingIds,
        trigger_jellyfin_refresh: true,
        strip_mb_ids: true,
      });
      window.dispatchEvent(new Event('mm:music-batch-started'));
      completeActivity(
        actId,
        `Batch #${res.batch_id} started (${matchingIds.length} finding(s))`,
        'Started',
      );
      selection.clear();
      onFindingsApplied?.();
    } catch (err) {
      const msg = err instanceof Error ? err.message : 'Unable to apply folder findings';
      failActivity(actId, msg);
      pushNotice(msg, 'danger');
    } finally {
      setApplyingFolders(false);
    }
  };

  return (
    <section aria-label="Music Folder Sovereignty Explorer" className="space-y-6">
      {/* Header */}
      <div className="flex flex-wrap items-end justify-between gap-4 border-b border-border pb-4">
        <div className="space-y-1">
          <h1 className="text-[20px] font-semibold tracking-tight text-foreground">
            Folder Sovereignty
          </h1>
          <p className="text-[13px] text-muted-foreground max-w-[70ch]">
            Directory layout under{' '}
            <code className="font-mono text-[12px] text-foreground-secondary">
              {musicRootInfo?.path ?? '/media/music'}
            </code>{' '}
            is the authoritative boundary for album clusters and box sets. Embedded tags are secondary.
          </p>
        </div>

        <button
          type="button"
          onClick={onTriggerScan}
          disabled={scanning}
          className="fluent-btn-secondary h-[34px] px-3.5 text-[12px] font-medium inline-flex items-center gap-2 whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-50"
        >
          <RefreshCw
            className={cn('h-3.5 w-3.5', scanning && 'animate-spin')}
            aria-hidden="true"
          />
          <span>{scanning ? 'Scanning Folders…' : 'Rescan Folder Tree'}</span>
        </button>
      </div>

      {/* Music Storage & Classification KPI Strip */}
      <div className="archival-card grid grid-cols-2 sm:grid-cols-5 divide-y sm:divide-y-0 sm:divide-x divide-border-side overflow-hidden">
        <div className="px-4 py-3 space-y-0.5">
          <p className="text-[12px] text-muted-foreground">Music Root Free</p>
          <p className="font-mono text-[18px] font-medium tabular-nums text-foreground">
            {formatGb(musicRootInfo?.free_space_gb)}
          </p>
          <p className="text-[11px] text-muted-foreground">
            {musicRootInfo?.exists
              ? musicRootInfo.writable
                ? 'Mounted read-write'
                : 'Mounted read-only'
              : 'Path not mounted'}
          </p>
        </div>
        <div className="px-4 py-3 space-y-0.5">
          <p className="text-[12px] text-muted-foreground">Classified Folders</p>
          <p className="font-mono text-[18px] font-medium tabular-nums text-foreground">
            {totalFoldersCount.toLocaleString()}
          </p>
          <p className="text-[11px] text-muted-foreground font-mono tabular-nums">
            {lastScan ? `${lastScan.tracks_indexed.toLocaleString()} tracks` : 'Ready to scan'}
          </p>
        </div>
        <div className="px-4 py-3 space-y-0.5">
          <p className="text-[12px] text-muted-foreground">Box Sets</p>
          <p className="font-mono text-[18px] font-medium tabular-nums text-foreground">
            {(roleCounts.BOX_SET_ROOT ?? 0).toLocaleString()}
          </p>
          <p className="text-[11px] text-muted-foreground">Unified single cluster</p>
        </div>
        <div className="px-4 py-3 space-y-0.5">
          <p className="text-[12px] text-muted-foreground">Album Roots</p>
          <p className="font-mono text-[18px] font-medium tabular-nums text-foreground">
            {(roleCounts.ALBUM_ROOT ?? 0).toLocaleString()}
          </p>
          <p className="text-[11px] text-muted-foreground">Atomic album units</p>
        </div>
        <div className="px-4 py-3 space-y-0.5 col-span-2 sm:col-span-1">
          <p className="text-[12px] text-muted-foreground">AppleDouble Skipped</p>
          <p className="font-mono text-[18px] font-medium tabular-nums text-foreground">
            {(lastScan?.appledouble_ignored ?? totalAppleDouble).toLocaleString()}
          </p>
          <p className="text-[11px] text-muted-foreground">._* &amp; OS junk ignored</p>
        </div>
      </div>

      {/* Role Filter Bar + Search */}
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div
          role="tablist"
          aria-label="Filter by folder role"
          className="inline-flex flex-wrap items-center border border-border-side bg-surface p-0.5 gap-0.5 rounded-[7px]"
        >
          {ROLE_FILTERS.map((opt) => {
            const count =
              opt.value === 'ALL' ? totalFoldersCount : (roleCounts[opt.value] ?? 0);
            const active = roleFilter === opt.value;
            return (
              <button
                key={opt.value}
                type="button"
                role="tab"
                aria-selected={active}
                onClick={() => onRoleFilterChange(opt.value)}
                className={cn(
                  'archival-tab-transition inline-flex items-baseline gap-1.5 px-2.5 py-1.5 text-[12px] whitespace-nowrap cursor-pointer rounded-[5px]',
                  active
                    ? 'bg-background font-medium text-foreground'
                    : 'text-muted-foreground hover:text-foreground',
                )}
              >
                <span>{opt.label}</span>
                <span className="font-mono text-[11px] tabular-nums text-muted-foreground">
                  {count}
                </span>
              </button>
            );
          })}
        </div>

        <label className="relative flex-1 min-w-[220px] max-w-[340px]">
          <span className="sr-only">Search folders</span>
          <Search
            className="pointer-events-none absolute left-3 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground"
            aria-hidden="true"
          />
          <input
            type="search"
            value={searchQuery}
            onChange={(e) => onSearchChange(e.target.value)}
            placeholder="Filter path, artist, album, catalog ID…"
            className="fluent-input w-full py-1.5 pl-8 pr-3 text-[13px] text-foreground placeholder:text-muted-foreground"
          />
        </label>
      </div>

      {/* Folder Tree Table / Empty / Loading States */}
      {loading ? (
        <div className="space-y-2" aria-busy="true">
          {Array.from({length: 5}).map((_, i) => (
            <div key={i} className="archival-card h-[44px]" />
          ))}
        </div>
      ) : items.length === 0 ? (
        <div className="archival-card px-6 py-10 text-center space-y-3">
          <p className="text-[14px] font-medium text-foreground">
            {totalFoldersCount === 0
              ? 'No music folders scanned yet'
              : 'No folders match the active role or search filter'}
          </p>
          <p className="text-[13px] text-muted-foreground max-w-[56ch] mx-auto">
            {totalFoldersCount === 0
              ? `Run a read-only folder scan against ${musicRootInfo?.path ?? '/media/music'} to classify Artist Containers, Box Sets, Album Roots, Disc Subfolders, and Dump Containers.`
              : 'Try switching back to All Folders or clearing your search query.'}
          </p>
          <div className="pt-1 flex items-center justify-center gap-3">
            {totalFoldersCount === 0 ? (
              <button
                type="button"
                onClick={onTriggerScan}
                disabled={scanning}
                className="fluent-btn-primary h-[36px] px-4 text-[13px] cursor-pointer disabled:opacity-50"
              >
                {scanning ? 'Scanning…' : 'Scan Music Root'}
              </button>
            ) : (
              <button
                type="button"
                onClick={() => {
                  onRoleFilterChange('ALL');
                  onSearchChange('');
                }}
                className="fluent-btn-secondary h-[32px] px-3.5 text-[12px] font-medium cursor-pointer"
              >
                Reset Filters
              </button>
            )}
          </div>
        </div>
      ) : (
        <div className="fluent-card overflow-x-auto">
          <table className="w-full border-collapse text-left text-[13px]">
            <thead>
              <tr className="border-b border-border text-[12px] text-muted-foreground">
                <th className="py-2.5 pl-4 pr-2 w-10">
                  <FluentCheckbox
                    checked={selection.allSelected}
                    indeterminate={selection.someSelected}
                    disabled={selectableFolderPaths.length === 0}
                    ariaLabel="Select all visible folders"
                    onToggle={() => selection.toggleAll()}
                  />
                </th>
                <th className="py-2.5 px-3 font-medium">Folder Path &amp; Role</th>
                <th className="py-2.5 px-3 font-medium">Parsed Artist / Album</th>
                <th className="py-2.5 px-3 font-medium">Catalog / Year</th>
                <th className="py-2.5 px-3 text-right font-medium">Tracks</th>
                <th className="py-2.5 pl-3 pr-4 text-right font-medium">Cohesion</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-border">
              {items.map((folder) => {
                const children = childrenByParent.get(folder.rel_path) ?? [];
                const canExpand = children.length > 0 || folder.cohesion_notes.length > 0;
                const isExpanded = expandedPaths.has(folder.rel_path);
                const cohesion = formatCohesionLabel(folder.cohesion_status);
                const selectable = folder.total_track_count > 0;
                const selected = selection.isSelected(folder.rel_path);

                return (
                  <tr
                    key={folder.rel_path}
                    className={cn(
                      'align-top hover:bg-[var(--fluent-layer-1-hover)] transition-colors',
                      selected && 'bg-[var(--fluent-accent-surface)]/45',
                    )}
                  >
                    <td className="py-2.5 pl-4 pr-2 align-top">
                      <div className="mt-0.5">
                        <FluentCheckbox
                          checked={selected}
                          disabled={!selectable}
                          ariaLabel={`Select folder ${folder.rel_path}`}
                          onToggle={(shiftKey) => selection.toggle(folder.rel_path, shiftKey)}
                        />
                      </div>
                    </td>

                    <td className="py-2.5 px-3 min-w-[240px]">
                      <div className="flex items-start gap-2">
                        {canExpand ? (
                          <button
                            type="button"
                            onClick={() => toggleExpand(folder.rel_path)}
                            aria-expanded={isExpanded}
                            aria-label={`Toggle details for ${folder.rel_path}`}
                            className="mt-0.5 text-muted-foreground hover:text-foreground cursor-pointer shrink-0"
                          >
                            {isExpanded ? (
                              <ChevronDown className="h-3.5 w-3.5" aria-hidden="true" />
                            ) : (
                              <ChevronRight className="h-3.5 w-3.5" aria-hidden="true" />
                            )}
                          </button>
                        ) : (
                          <span className="inline-block w-3.5 shrink-0" aria-hidden="true" />
                        )}

                        <div className="min-w-0 space-y-0.5">
                          <div className="font-mono text-[12px] text-foreground break-all">
                            {folder.rel_path}
                          </div>
                          <div className="text-[12px] text-muted-foreground">
                            <span>{ROLE_LABELS[folder.role]}</span>
                            {folder.disc_no !== null && (
                              <>
                                <span aria-hidden="true"> · </span>
                                <span className="font-mono tabular-nums">
                                  Disc {folder.disc_no}
                                </span>
                              </>
                            )}
                            {folder.disc_count > 0 && (
                              <>
                                <span aria-hidden="true"> · </span>
                                <span className="font-mono tabular-nums">
                                  {folder.disc_count} disc{folder.disc_count === 1 ? '' : 's'}
                                </span>
                              </>
                            )}
                            {folder.appledouble_count > 0 && (
                              <>
                                <span aria-hidden="true"> · </span>
                                <span className="font-mono tabular-nums">
                                  {folder.appledouble_count} ._* skipped
                                </span>
                              </>
                            )}
                          </div>

                          {isExpanded && (
                            <div className="pt-2 space-y-1.5 text-[12px]">
                              {folder.cohesion_notes.length > 0 && (
                                <ul className="space-y-0.5 text-warning">
                                  {folder.cohesion_notes.map((note, idx) => (
                                    <li key={idx}>• {note}</li>
                                  ))}
                                </ul>
                              )}
                              {children.length > 0 && (
                                <div className="border-t border-border pt-1.5 space-y-1">
                                  {children.map((ch) => (
                                    <div
                                      key={ch.rel_path}
                                      className="flex items-center justify-between gap-3 text-muted-foreground"
                                    >
                                      <span className="font-mono truncate">
                                        {ch.folder_name}
                                        {ch.disc_no !== null ? ` (Disc ${ch.disc_no})` : ''}
                                      </span>
                                      <span className="font-mono tabular-nums shrink-0">
                                        {ROLE_LABELS[ch.role]} · {ch.total_track_count} tracks
                                      </span>
                                    </div>
                                  ))}
                                </div>
                              )}
                            </div>
                          )}
                        </div>
                      </div>
                    </td>

                    <td className="py-2.5 px-3 min-w-[200px]">
                      {folder.parsed_artist || folder.parsed_album ? (
                        <div className="space-y-0.5">
                          <div className="text-foreground font-medium">
                            {folder.parsed_album ?? folder.parsed_artist}
                          </div>
                          {folder.parsed_album && folder.parsed_artist && (
                            <div className="text-[12px] text-muted-foreground">
                              {folder.parsed_artist}
                            </div>
                          )}
                        </div>
                      ) : (
                        <span className="text-muted-foreground">—</span>
                      )}
                    </td>

                    <td className="py-2.5 px-3 font-mono text-[12px] tabular-nums text-foreground-secondary whitespace-nowrap">
                      {[folder.catalog_id, folder.parsed_year?.toString()]
                        .filter(Boolean)
                        .join(' · ') || '—'}
                    </td>

                    <td className="py-2.5 px-3 text-right font-mono text-[12px] tabular-nums text-foreground whitespace-nowrap">
                      {folder.total_track_count.toLocaleString()}
                    </td>

                    <td className="py-2.5 pl-3 pr-4 text-right whitespace-nowrap">
                      <span className={cn('text-[12px] font-medium', cohesion.toneClass)}>
                        {cohesion.label}
                      </span>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}

      {/* Floating Bottom-Center Bulk Action Bar */}
      <BulkActionBar
        selectedCount={selection.count}
        totalSelectableCount={selectableFolderPaths.length}
        onSelectAll={() => selection.selectAll()}
        onClear={selection.clear}
      >
        <button
          type="button"
          disabled={applyingFolders}
          onClick={() => void handleApplySelectedFolders()}
          className="fluent-btn-primary h-[30px] px-3 text-[12px] inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-50"
        >
          <Play className="h-3 w-3" aria-hidden="true" />
          <span>Apply Folder Findings ({selection.count})</span>
        </button>

        <button
          type="button"
          disabled={scanning}
          onClick={onTriggerScan}
          className="fluent-btn-secondary h-[30px] px-2.5 text-[12px] font-medium inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-50"
        >
          <RefreshCw className={cn('h-3 w-3', scanning && 'animate-spin')} aria-hidden="true" />
          <span>Rescan</span>
        </button>
      </BulkActionBar>
    </section>
  );
}
