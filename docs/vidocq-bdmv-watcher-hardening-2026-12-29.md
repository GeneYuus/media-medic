# Media Medic — Vidocq (2001) BDMV Corruption & Watcher Hardening Fixes (2026-12-29)

## Summary
Resolved playback failure and stale metadata caching for *Vidocq (2001)* in Jellyfin after concurrent `medic-watch.sh` / `ffmpeg` remux attempts corrupted the original 14.3 GB MKV, and hardened `/usr/local/bin/medic-watch.sh` inside `media-medic`.

## Mounts Observed on `media-medic`
- `D:/Control4/Backups` -> `/control4`
- `C:/Jellyserve/RemuxOut` -> `/remux-out`
- `C:/Jellyserve/RemuxWork` -> `/remux-work`
- `C:/Temp/media-medic` -> `/staging`
- `D:/Jellymedia/Movies` -> `/media/movies`
- `D:/Jellymedia/TV` -> `/media/tv`
- `D:/Jellymedia/Music` -> `/media/music`, `/music/jellyfin`

## Fixes & Verification
- Verified `/media/movies/Vidocq (2001)/Vidocq (2001).mkv` (`3742647630` bytes, `4945.916s`, `h264` + `ac3` 5.1) and `01:15:00` seek (`SEEK_EXIT=0`).
- Completed Radarr `RefreshMovie` (movie ID `22`, command `534850`).
- Cleared stale Jellyfin transcode session `ade5fa3552aef480aedb6f8dbd52e193` and re-verified the mount via `/usr/lib/jellyfin-ffmpeg/ffprobe`.
- Deployed hardened `medic-watch.sh` (3,160 bytes) with atomic `/tmp/medic-watch.lock` + PID recovery, 60s write-settling guard, duration-first `.sig` check, `mkvmerge` / `ffmpeg -fflags +genpts+igndts` staging, post-remux decode gate, and 10-minute failure backoff (confirmed single daemon PID `4949`).
