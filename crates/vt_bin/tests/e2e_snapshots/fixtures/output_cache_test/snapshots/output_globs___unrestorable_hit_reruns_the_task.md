# output_globs___unrestorable_hit_reruns_the_task

A hit whose outputs can't be restored, because another run evicted its archive or the archive can't be unpacked, is a miss: its cached run is removed with its archive, and the task runs. It never passes without running.

## `vt run build`

first run — cache miss, writes the archive

```
$ vtt write-file dist/output.txt built
```

## `vtt rm --ext .tar.zst node_modules/.vite/task-cache`

delete the archive

```
```

## `vt run build`

the archive is gone, so the task runs and stores a new one

```
$ vtt write-file dist/output.txt built
```

## `vt run build`

the new run hits

```
$ vtt write-file dist/output.txt built ◉ cache hit, replaying

---
vt run: cache hit.
```

## `vtt rm -rf dist`

```
```

## `vtt write-file dist file`

a file where the output directory goes makes unpacking the archive fail

```
```

## `vt run build`

the hit can't be restored, so the task runs, and fails for the same reason

**Exit code:** 1

```
$ vtt write-file dist/output.txt built
<os error>
```

## `vtt list-dir node_modules/.vite/task-cache --ext .tar.zst --recursive`

the cached run went with its archive

```
```

## `vtt rm dist`

```
```

## `vt run build`

nothing is cached, so the task runs

```
$ vtt write-file dist/output.txt built
```
