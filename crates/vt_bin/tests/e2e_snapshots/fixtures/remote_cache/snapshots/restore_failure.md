# restore_failure

## `remote-cache-server start`

```
```

## `VP_REMOTE_CACHE=read-write VP_RUN_INTERNAL_HIDE_PENDING_UPLOADS=1 remote-cache-server run --github-actions vt run build`

```
$ vtt write-file dist/output.txt built

[remote-cache] POST /fetch 404
[remote-cache] POST /store 200
```

## `vt cache clean`

```
```

## `vtt rm -rf dist`

```
```

## `vtt write-file dist file`

A file where the output directory goes makes restoring fail.

```
```

## `remote-cache-server run vt run build`

The remote hit can't be restored, so it's a miss: the task runs, and fails for the same reason.

**Exit code:** 1

```
$ vtt write-file dist/output.txt built
<os error>

[remote-cache] POST /fetch 200 exact [1]
[remote-cache] GET /blob/1 200
```

## `vt run --last-details`

The task ran and failed.

**Exit code:** 1

```

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    Vite+ Task Runner • Execution Summary
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Statistics:   1 task • 0 cache hits • 1 cache miss • 1 failed
Performance:  0% cache hit rate

Task Details:
────────────────────────────────────────────────
  [1] remote-cache#build: $ vtt write-file dist/output.txt built ✗ (exit code: 1)
      → Cache miss: no previous cache entry found
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
```

## `vtt list-dir node_modules/.vite/task-cache --ext .tar.zst --recursive`

The downloaded archive was removed, and the entry wasn't cached locally.

```
```

## `vtt rm dist`

```
```

## `remote-cache-server run vt run build`

Nothing was cached locally, so the remote entry is fetched and restored again.

```
$ vtt write-file dist/output.txt built ◉ remote cache hit, replaying

---
vt run: remote cache hit.
[remote-cache] POST /fetch 200 exact [1]
[remote-cache] GET /blob/1 200
```

## `remote-cache-server stop`

```
```
