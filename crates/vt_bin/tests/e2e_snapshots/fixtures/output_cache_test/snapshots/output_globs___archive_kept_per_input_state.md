# output_globs___archive_kept_per_input_state

A task keeps a cached run per state of its inputs, each with its archive. After an input changes and is changed back, the first run hits and its archive is restored. An archive is removed only with its run, when a run with the same inputs replaces it or the oldest is evicted.

## `vt run build`

first run — cache miss, writes archive A

```
$ vtt write-file dist/output.txt built
```

## `vtt list-dir node_modules/.vite/task-cache --ext .tar.zst --recursive`

exactly one archive on disk

```
<uuid>.tar.zst
```

## `vtt replace-file-content src/main.ts initial changed`

modify an input so the next run is a cache miss

```
```

## `vt run build`

second run — cache miss, writes archive B and keeps A

```
$ vtt write-file dist/output.txt built ○ cache miss: 'src/main.ts' modified, executing
```

## `vtt replace-file-content src/main.ts changed initial`

change the input back

```
```

## `vt run build`

third run — hits the first run, restoring archive A

```
$ vtt write-file dist/output.txt built ◉ cache hit, replaying

---
vt run: cache hit.
```

## `vtt list-dir node_modules/.vite/task-cache --ext .tar.zst --recursive`

both archives on disk

```
<uuid>.tar.zst
<uuid>.tar.zst
```
