//! Units (`cache.units`): one task process runs every unit whose entry
//! missed, such as the changed test files of a Vitest run, and each unit
//! that passed is stored on its own.
//!
//! A hit must never hide a failing or changed unit, so whatever can't be
//! told apart counts for every unit. A unit's inputs are:
//! - the files the tool reports the unit loaded through the task's main
//!   process (the modules a test file imports),
//! - every access of the process that ran the unit and of the processes it
//!   started,
//! - every other access of the run, except the main process's reads of
//!   files some unit reported loading after the first unit started: those
//!   are the main process serving the units' modules.

use std::{
    collections::BTreeMap,
    io::Write,
    sync::{Arc, OnceLock},
    time::Duration,
};

use rustc_hash::{FxHashMap, FxHashSet};
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use vt_graph::config::ResolvedGlobConfig;
use vt_path::{AbsolutePath, AbsolutePathBuf, RelativePathBuf};
use vt_plan::cache_metadata::CacheMetadata;
use vt_server::{Reports, UnitStatus};
use vt_str::Str;

use super::{
    CacheLookup, CacheState, Report,
    glob::{collect_glob_paths, compute_globbed_inputs},
    pipe::{OutputKind, StdOutput},
    spawn::ChildOutcome,
};
use crate::session::{
    cache::{
        CacheEntryValue, CacheHit, CacheHitSource, CacheMiss, ExecutionCache, FileCheck,
        run_off_thread,
    },
    event::{CacheErrorKind, CacheNotUpdatedReason, CacheUpdateStatus, ExecutionError, RunKind},
};

/// The env that names the units file of a run: JSON with the units to
/// `skip`, whose entries hit, and those to `run`, as absolute paths. The task
/// runs everything but the skipped units, so a unit the runner doesn't know
/// still runs.
pub const UNITS_FILE_ENV_NAME: &str = "VP_RUN_UNITS_FILE";

/// What a run of a units task needs after the lookup.
pub(super) struct UnitsPlan {
    /// Every unit, sorted.
    units: Vec<RelativePathBuf>,
    hits: usize,
    file: UnitsFile,
}

impl UnitsPlan {
    pub(super) fn file_path(&self) -> &AbsolutePath {
        &self.file.0
    }

    fn contains(&self, unit: &RelativePathBuf) -> bool {
        self.units.binary_search(unit).is_ok()
    }
}

/// The units file, removed when the run is over.
struct UnitsFile(AbsolutePathBuf);

impl Drop for UnitsFile {
    fn drop(&mut self) {
        // Best-effort: it lives in the task cache, which nothing tracks.
        let _ = std::fs::remove_file(self.0.as_path());
    }
}

#[derive(Serialize)]
struct UnitsFileContent<'a> {
    skip: Vec<&'a AbsolutePath>,
    run: Vec<&'a AbsolutePath>,
}

/// Look up every unit. All hit: a hit that replays each unit's output.
/// Otherwise a miss, with the units file written for the run. An empty
/// unit list is a miss too, so the task runs. The message says which.
#[expect(clippy::too_many_arguments, reason = "forwarded from the spawn pipeline")]
pub(super) async fn lookup<'a>(
    metadata: &'a CacheMetadata,
    units_config: &ResolvedGlobConfig,
    cache: &ExecutionCache,
    workspace_root: &Arc<AbsolutePath>,
    cache_dir: &AbsolutePath,
    run_kind: RunKind,
    file_check: FileCheck,
    cancel_token: &CancellationToken,
) -> Result<(CacheLookup<'a>, Option<UnitsPlan>, Str), Report> {
    let lookup_error = |source: anyhow::Error| {
        Report::failed(ExecutionError::Cache { kind: CacheErrorKind::Lookup, source })
    };
    let (root, input_config, units_config) =
        (Arc::clone(workspace_root), metadata.input_config.clone(), units_config.clone());
    let (mut units, globbed_inputs) = run_off_thread(cancel_token, move || {
        let units =
            collect_glob_paths(&root, &units_config.positive_globs, &units_config.negative_globs)?;
        let globbed_inputs = compute_globbed_inputs(
            &root,
            &input_config.positive_globs,
            &input_config.negative_globs,
        )?;
        anyhow::Ok((units, globbed_inputs))
    })
    .await
    .ok_or(Report::Cancelled)?
    .map_err(lookup_error)?;
    units.sort();
    units.dedup();
    let globbed_inputs = Arc::new(globbed_inputs);

    let looked_up = cache
        .lookup_units(
            metadata,
            &globbed_inputs,
            workspace_root,
            &units,
            run_kind,
            file_check,
            cancel_token,
        )
        .await
        .map_err(lookup_error)?
        .ok_or(Report::Cancelled)?;

    let mut first_miss = None;
    let mut hit_values = Vec::new();
    let (mut skip, mut run) = (Vec::new(), Vec::new());
    for (unit, result) in units.iter().zip(looked_up) {
        let path = workspace_root.join(unit);
        match result {
            Ok(value) => {
                hit_values.push(value);
                skip.push(path);
            }
            Err(miss) => {
                first_miss.get_or_insert(miss);
                run.push(path);
            }
        }
    }

    let miss = if units.is_empty() { Some(CacheMiss::NotFound) } else { first_miss };
    let Some(miss) = miss else {
        let mut std_outputs = Vec::new();
        for value in &hit_values {
            std_outputs.extend(value.std_outputs.iter().cloned());
        }
        let duration = hit_values.iter().map(|value| value.duration).max().unwrap_or_default();
        let hit = CacheHit {
            value: CacheEntryValue {
                post_run_fingerprint: super::fingerprint::PostRunFingerprint::default(),
                std_outputs: std_outputs.into(),
                duration,
                globbed_inputs: BTreeMap::new(),
                output_archive: None,
            },
            source: CacheHitSource::Local,
            baseline: None,
        };
        let message = vt_str::format!(
            "vp units: all {} units cached, nothing to run
",
            units.len()
        );
        return Ok((CacheLookup::Hit { hit, metadata }, None, message));
    };

    let message = vt_str::format!(
        "vp units: {} of {} units cached, running {}
",
        skip.len(),
        units.len(),
        run.len()
    );
    let lookup = CacheLookup::Miss { miss, globbed_inputs: Arc::unwrap_or_clone(globbed_inputs) };
    if run_kind == RunKind::Dry {
        return Ok((lookup, None, message));
    }

    let file =
        UnitsFile(cache_dir.join(vt_str::format!("units-{}.json", uuid::Uuid::new_v4()).as_str()));
    let content = UnitsFileContent {
        skip: skip.iter().map(AbsolutePathBuf::as_absolute_path).collect(),
        run: run.iter().map(AbsolutePathBuf::as_absolute_path).collect(),
    };
    serde_json::to_vec(&content)
        .map_err(anyhow::Error::from)
        .and_then(|bytes| Ok(std::fs::write(file.0.as_path(), bytes)?))
        .map_err(lookup_error)?;
    Ok((lookup, Some(UnitsPlan { units, hits: skip.len(), file }), message))
}

/// One unit's results in a run, merged when the tool reported it more than
/// once (a test file in two projects): it passed only if every report did.
#[derive(Default)]
struct UnitResult {
    passed: bool,
    statuses: Vec<UnitStatus>,
    pids: Vec<u32>,
    modules: FxHashSet<RelativePathBuf>,
    output: Vec<u8>,
}

/// Store an entry for each unit that passed, and remove the entries of the
/// units that didn't. Every outcome returns a `(status, error)` pair for the
/// caller's single `finish()`; what was stored is written to `log`.
#[expect(clippy::too_many_arguments, reason = "the run's full context is needed")]
#[expect(clippy::too_many_lines, reason = "the guard clauses of one decision, in order")]
pub(super) async fn update(
    cache: &ExecutionCache,
    workspace_root: &Arc<AbsolutePath>,
    cache_dir: &AbsolutePath,
    state: CacheState<'_>,
    plan: &UnitsPlan,
    outcome: &ChildOutcome,
    reports: Option<&Reports>,
    duration: Duration,
    cancel_token: &CancellationToken,
    log: &mut dyn Write,
) -> (CacheUpdateStatus, Option<ExecutionError>) {
    let not_updated = |reason| (CacheUpdateStatus::NotUpdated(reason), None);
    let update_error = |source: anyhow::Error| {
        (
            CacheUpdateStatus::NotUpdated(CacheNotUpdatedReason::CacheDisabled),
            Some(ExecutionError::Cache { kind: CacheErrorKind::Update, source }),
        )
    };
    let CacheState { metadata, globbed_inputs, tracking, .. } = state;
    let Some(reports) = reports else {
        return not_updated(CacheNotUpdatedReason::CacheDisabled);
    };

    let mut results: BTreeMap<RelativePathBuf, UnitResult> = BTreeMap::new();
    let mut unknown = Vec::new();
    for report in &reports.units {
        let Some(unit) = relative(&report.unit, workspace_root).filter(|unit| plan.contains(unit))
        else {
            unknown.push(report.unit.as_path().display().to_string());
            continue;
        };
        // The main process reads the unit's own file to serve it, as it
        // does the unit's modules.
        let result = results.entry(unit.clone()).or_insert_with(|| UnitResult {
            passed: true,
            modules: FxHashSet::from_iter([unit]),
            ..Default::default()
        });
        result.passed &= report.status == UnitStatus::Passed;
        result.statuses.push(report.status);
        result.pids.push(report.pid);
        result.modules.extend(report.modules.iter().filter_map(|m| relative(m, workspace_root)));
        result.output.extend_from_slice(&report.output);
    }

    // Whatever else happened, a unit that didn't pass loses the version that
    // matches its inputs, if another run stored one meanwhile.
    let failed: Vec<RelativePathBuf> =
        results.iter().filter(|(_, result)| !result.passed).map(|(unit, _)| unit.clone()).collect();
    if !failed.is_empty() {
        let current = Arc::new(globbed_inputs.clone());
        match cache
            .remove_matching_units(metadata, &current, workspace_root, &failed, cancel_token)
            .await
        {
            Ok(Some(())) => {}
            Ok(None) => return not_updated(CacheNotUpdatedReason::Cancelled),
            Err(err) => return update_error(err),
        }
    }
    if cancel_token.is_cancelled() {
        return not_updated(CacheNotUpdatedReason::Cancelled);
    }
    if !unknown.is_empty() {
        // The task ran something the units don't cover; skipping hits could
        // leave it unrun.
        let _ = writeln!(
            log,
            "vp units: nothing stored, the task reported units that cache.units doesn't match: {}",
            unknown.join(", ")
        );
        return not_updated(CacheNotUpdatedReason::CacheDisabled);
    }
    let any_failed = results.values().any(|result| result.statuses.contains(&UnitStatus::Failed));
    if !outcome.exit_status.success() && !any_failed {
        let _ = writeln!(
            log,
            "vp units: nothing stored, the task failed without a failing unit ({})",
            outcome.exit_status
        );
        return not_updated(CacheNotUpdatedReason::NonZeroExitStatus);
    }

    #[cfg(fspy)]
    let Some(Ok(path_accesses)) = outcome.path_accesses.as_ref().map(Result::as_ref) else {
        return not_updated(if outcome.path_accesses.is_none() {
            CacheNotUpdatedReason::FspyUnsupported
        } else {
            CacheNotUpdatedReason::TrackingIncomplete
        });
    };
    #[cfg(not(fspy))]
    {
        let _ = (tracking, globbed_inputs, cache_dir, duration);
        return not_updated(CacheNotUpdatedReason::FspyUnsupported);
    }

    #[cfg(fspy)]
    {
        let Some(fspy) = tracking.fspy.as_ref() else {
            return not_updated(CacheNotUpdatedReason::FspyUnsupported);
        };
        let (tracked_envs, tracked_env_queries) =
            match super::cache_update::collect_tracked_reports(Some(reports), metadata) {
                Ok(tracked) => tracked,
                Err(err) => {
                    return (
                        CacheUpdateStatus::NotUpdated(CacheNotUpdatedReason::CacheDisabled),
                        Some(ExecutionError::PostRunFingerprint(err)),
                    );
                }
            };
        let ignored_inputs =
            super::cache_update::normalize_ignored_paths(&reports.ignored_inputs, workspace_root);
        let passed: Vec<(&RelativePathBuf, &UnitResult)> =
            results.iter().filter(|(_, result)| result.passed).collect();
        let entries = match fingerprint_units(
            path_accesses,
            &results,
            &passed,
            &fspy.input_negative_globs,
            &ignored_inputs,
            workspace_root,
            cache_dir,
            &globbed_inputs,
            tracked_envs,
            tracked_env_queries,
        ) {
            Ok(entries) => entries,
            Err(err) => {
                return (
                    CacheUpdateStatus::NotUpdated(CacheNotUpdatedReason::CacheDisabled),
                    Some(ExecutionError::PostRunFingerprint(err)),
                );
            }
        };

        let stored = entries.len();
        let values: Vec<(&RelativePathBuf, CacheEntryValue)> = passed
            .iter()
            .zip(entries)
            .map(|((unit, result), post_run_fingerprint)| {
                let value = CacheEntryValue {
                    post_run_fingerprint,
                    std_outputs: Arc::from([StdOutput {
                        kind: OutputKind::StdOut,
                        content: result.output.clone(),
                    }]),
                    duration,
                    globbed_inputs: globbed_inputs.clone(),
                    output_archive: None,
                };
                (*unit, value)
            })
            .collect();
        if let Err(err) = cache.record_units(metadata, &values).await {
            return update_error(err);
        }
        let names = |status: UnitStatus| {
            let units: Vec<&str> = results
                .iter()
                .filter(|(_, result)| result.statuses.contains(&status))
                .map(|(unit, _)| unit.as_str())
                .collect();
            match units.len() {
                0 => Str::from("none"),
                count if count <= 10 => Str::from(units.join(", ")),
                count => vt_str::format!("{count} ({}, …)", units[..10].join(", ")),
            }
        };
        let unreported = plan.units.len() - plan.hits - results.len();
        let _ = writeln!(
            log,
            "vp units: stored {stored}; not stored: failed {}; flaky {}; unreported {unreported}",
            names(UnitStatus::Failed),
            names(UnitStatus::Flaky),
        );
        if stored == 0 {
            return not_updated(if outcome.exit_status.success() {
                CacheNotUpdatedReason::CacheDisabled
            } else {
                CacheNotUpdatedReason::NonZeroExitStatus
            });
        }
        (CacheUpdateStatus::Updated { upload_error: Arc::new(OnceLock::new()) }, None)
    }
}

/// `path` relative to the workspace root, or `None` outside it.
fn relative(path: &AbsolutePath, workspace_root: &AbsolutePath) -> Option<RelativePathBuf> {
    path.strip_prefix(workspace_root).ok().flatten()?.clean().ok()
}

/// The post-run fingerprint of each unit in `passed`, in order. Every path
/// is fingerprinted once, then each unit keeps its own inputs.
#[cfg(fspy)]
#[expect(clippy::too_many_arguments, reason = "the inputs of one fingerprint")]
fn fingerprint_units(
    path_accesses: &fspy::PathAccessIterable,
    results: &BTreeMap<RelativePathBuf, UnitResult>,
    passed: &[(&RelativePathBuf, &UnitResult)],
    input_negative_globs: &vt_glob::path::PathGlobSet<'_>,
    ignored_inputs: &FxHashSet<RelativePathBuf>,
    workspace_root: &AbsolutePath,
    cache_dir: &AbsolutePath,
    globbed_inputs: &BTreeMap<RelativePathBuf, u64>,
    tracked_envs: super::cache_update::TrackedEnvValues,
    tracked_env_queries: super::cache_update::TrackedEnvQueryValues,
) -> anyhow::Result<Vec<super::fingerprint::PostRunFingerprint>> {
    use super::{
        cache_update::is_ignored, fingerprint::PostRunFingerprint, rebuildable::Rebuildable,
        tracked_accesses::TrackedPathAccesses,
    };
    use crate::collections::HashMap;

    let records: Vec<fspy::Record<'_>> = path_accesses.iter_records().collect();
    let unit_pids: Vec<(usize, u32)> = results
        .values()
        .enumerate()
        .flat_map(|(index, result)| result.pids.iter().map(move |pid| (index, *pid)))
        .collect();
    let attribution = attribute(&records, &unit_pids);

    let cache_root = cache_dir.parent().unwrap_or(cache_dir);
    let track = |accesses: &[fspy::PathAccess<'_>]| {
        TrackedPathAccesses::from_accesses(accesses.iter().copied(), workspace_root, cache_root)
    };
    let shared = track(&attribution.shared);
    let prepared = track(&attribution.prepared);
    let served = track(&attribution.served);
    let own: Vec<TrackedPathAccesses> = attribution.units.iter().map(|a| track(a)).collect();

    let modules: FxHashSet<&RelativePathBuf> =
        results.values().flat_map(|result| &result.modules).collect();
    let keep = |path: &RelativePathBuf| {
        !input_negative_globs.is_match(path.as_str()) && !is_ignored(path, ignored_inputs)
    };
    let mut shared_reads: HashMap<RelativePathBuf, super::fingerprint::PathRead> =
        HashMap::default();
    let prepared_reads =
        prepared.path_reads.iter().filter(|(path, _)| !results.contains_key(*path));
    let served_reads = served.path_reads.iter().filter(|(path, _)| !modules.contains(path));
    for (path, read) in shared.path_reads.iter().chain(prepared_reads).chain(served_reads) {
        if keep(path) {
            shared_reads.entry(path.clone()).or_insert(*read).read_dir_entries |=
                read.read_dir_entries;
        }
    }

    let mut written = FxHashSet::default();
    let mut rename_targets = FxHashSet::default();
    let mut mkdirs = FxHashSet::default();
    for tracked in own.iter().chain([&shared, &prepared, &served]) {
        written.extend(tracked.path_writes.iter().cloned());
        rename_targets.extend(tracked.rename_targets.iter().cloned());
        mkdirs.extend(tracked.mkdirs.iter().cloned());
    }
    let rebuildable = Rebuildable::new(written, rename_targets, mkdirs, workspace_root)
        .with_folders(workspace_root);

    let index_of: FxHashMap<&RelativePathBuf, usize> =
        results.keys().enumerate().map(|(index, unit)| (unit, index)).collect();
    let unit_reads: Vec<HashMap<RelativePathBuf, super::fingerprint::PathRead>> = passed
        .iter()
        .map(|(unit, result)| {
            let mut reads = shared_reads.clone();
            for (path, read) in &own[index_of[unit]].path_reads {
                if keep(path) {
                    reads.entry(path.clone()).or_insert(*read).read_dir_entries |=
                        read.read_dir_entries;
                }
            }
            for module in &result.modules {
                if keep(module) {
                    reads
                        .entry(module.clone())
                        .or_insert(super::fingerprint::PathRead { read_dir_entries: false });
                }
            }
            reads
        })
        .collect();

    let mut all_reads: HashMap<RelativePathBuf, super::fingerprint::PathRead> = HashMap::default();
    for reads in &unit_reads {
        for (path, read) in reads {
            all_reads.entry(path.clone()).or_insert(*read).read_dir_entries |=
                read.read_dir_entries;
        }
    }
    let all = PostRunFingerprint::create(
        &all_reads,
        &rebuildable,
        input_negative_globs,
        ignored_inputs,
        workspace_root,
        globbed_inputs,
        tracked_envs,
        tracked_env_queries,
    )?;
    Ok(unit_reads
        .iter()
        .map(|reads| PostRunFingerprint {
            inferred_inputs: unit_inputs(&all.inferred_inputs, reads),
            tracked_envs: all.tracked_envs.clone(),
            tracked_env_queries: all.tracked_env_queries.clone(),
        })
        .collect())
}

/// The inputs of one unit, which read `reads`, out of `all`, the inputs
/// of every unit of the run fingerprinted together.
#[cfg(fspy)]
fn unit_inputs(
    all: &crate::collections::HashMap<RelativePathBuf, super::fingerprint::InferredInput>,
    reads: &crate::collections::HashMap<RelativePathBuf, super::fingerprint::PathRead>,
) -> crate::collections::HashMap<RelativePathBuf, super::fingerprint::InferredInput> {
    use super::fingerprint::PathFingerprint;

    all.iter()
        .filter_map(|(path, input)| {
            let read = reads.get(path)?;
            let mut input = input.clone();
            // Another unit listed the folder; this one only opened it, so the
            // entries aren't this unit's input.
            if !read.read_dir_entries
                && matches!(input.fingerprint, PathFingerprint::Folder(Some(_)))
            {
                input.fingerprint = PathFingerprint::Folder(None);
            }
            Some((path.clone(), input))
        })
        .collect()
}

/// A run's accesses, by whom they count for.
#[cfg(fspy)]
#[derive(Debug, Default, PartialEq, Eq)]
struct Attribution<'r> {
    /// Per unit index: the accesses of the unit's processes, those it
    /// started and theirs.
    units: Vec<Vec<fspy::PathAccess<'r>>>,
    /// Accesses that count for every unit.
    shared: Vec<fspy::PathAccess<'r>>,
    /// Accesses of the processes that started units, before the first unit
    /// started, such as loading the config and collecting the units. Reads
    /// of a unit's own file among them are that unit's (a test runner reads
    /// each test file for its settings); the rest count for every unit.
    prepared: Vec<fspy::PathAccess<'r>>,
    /// Accesses of the processes that started units, after the first unit
    /// started. Reads of a unit's own file or reported modules among them
    /// are that unit's; the rest count for every unit.
    served: Vec<fspy::PathAccess<'r>>,
}

/// Split `records` by process. `unit_pids` pairs unit indexes with the
/// process each was reported to run in. A process whose id was used by more
/// than one started process in the run can't be told apart from the other,
/// so its accesses, and those of every process below it, are shared; so are
/// those of a unit process that no traced process started.
#[cfg(fspy)]
fn attribute<'r>(records: &[fspy::Record<'r>], unit_pids: &[(usize, u32)]) -> Attribution<'r> {
    use fspy::{PidAccess, ProcessCreated, Record};

    let mut started: FxHashMap<u32, (u32, usize)> = FxHashMap::default();
    let mut reused: FxHashSet<u32> = FxHashSet::default();
    let mut children: FxHashMap<u32, Vec<u32>> = FxHashMap::default();
    for (index, record) in records.iter().enumerate() {
        if let Record::ProcessCreated(ProcessCreated { parent_pid, child_pid }) = *record {
            if started.insert(child_pid, (parent_pid, index)).is_some() {
                reused.insert(child_pid);
            }
            children.entry(parent_pid).or_default().push(child_pid);
        }
    }

    let unit_count = unit_pids.iter().map(|(index, _)| index + 1).max().unwrap_or(0);
    let mut owners: FxHashMap<u32, Vec<usize>> = FxHashMap::default();
    let mut servers: FxHashSet<u32> = FxHashSet::default();
    let mut first_start = usize::MAX;
    for &(unit, pid) in unit_pids {
        if reused.contains(&pid) {
            continue;
        }
        let Some(&(parent, index)) = started.get(&pid) else {
            continue;
        };
        servers.insert(parent);
        first_start = first_start.min(index);
        let mut stack = vec![pid];
        while let Some(process) = stack.pop() {
            if reused.contains(&process) {
                continue;
            }
            let units = owners.entry(process).or_default();
            if units.contains(&unit) {
                continue;
            }
            units.push(unit);
            stack.extend(children.get(&process).into_iter().flatten().copied());
        }
    }
    // A process that serves units isn't one unit's.
    owners.retain(|pid, _| !servers.contains(pid));

    let mut attribution =
        Attribution { units: vec![Vec::new(); unit_count], ..Attribution::default() };
    for (index, record) in records.iter().enumerate() {
        let Record::Access(PidAccess { pid, access }) = *record else {
            continue;
        };
        if matches!(access, fspy::PathAccess::ReadDir(_)) {
            let category = if owners.contains_key(&pid) {
                "unit"
            } else if servers.contains(&pid) {
                if index > first_start { "served" } else { "prepared" }
            } else {
                "shared"
            };
            tracing::trace!(pid, category, ?access, "listed a folder");
        }
        if let Some(units) = owners.get(&pid) {
            for &unit in units {
                attribution.units[unit].push(access);
            }
        } else if servers.contains(&pid) {
            if index > first_start {
                attribution.served.push(access);
            } else {
                attribution.prepared.push(access);
            }
        } else {
            attribution.shared.push(access);
        }
    }
    attribution
}

#[cfg(all(test, fspy))]
mod tests {
    use fspy::{IpcPath, PathAccess, PidAccess, ProcessCreated, Record};

    use super::*;

    fn path(name: &str) -> &'static IpcPath {
        #[cfg(unix)]
        {
            <&IpcPath>::from(std::ffi::OsStr::new(Box::leak(name.to_owned().into_boxed_str())))
        }
        #[cfg(windows)]
        {
            let wide: Vec<u16> = name.encode_utf16().collect();
            IpcPath::from_wide(Box::leak(wide.into_boxed_slice()))
        }
    }

    fn read(pid: u32, name: &str) -> Record<'static> {
        Record::Access(PidAccess { pid, access: PathAccess::Read(path(name)) })
    }

    const fn start(parent_pid: u32, child_pid: u32) -> Record<'static> {
        Record::ProcessCreated(ProcessCreated { parent_pid, child_pid })
    }

    fn reads(names: &[&str]) -> Vec<PathAccess<'static>> {
        names.iter().map(|name| PathAccess::Read(path(name))).collect()
    }

    #[test]
    fn unit_processes_and_their_children_own_their_accesses() {
        // 1 is the main process, 10 and 20 run units 0 and 1, 11 is started
        // by 10.
        let records = [
            read(1, "config"),
            start(1, 10),
            start(1, 20),
            read(1, "module"),
            read(10, "fixture-a"),
            start(10, 11),
            read(11, "child-of-a"),
            read(20, "fixture-b"),
            read(99, "unknown"),
        ];
        let attribution = attribute(&records, &[(0, 10), (1, 20)]);
        assert_eq!(
            attribution,
            Attribution {
                units: vec![reads(&["fixture-a", "child-of-a"]), reads(&["fixture-b"])],
                shared: reads(&["unknown"]),
                prepared: reads(&["config"]),
                served: reads(&["module"]),
            }
        );
    }

    #[test]
    fn a_reused_process_id_is_shared() {
        // 10 runs unit 0, exits, and its id is reused for a process the main
        // process starts: neither can be told apart, so both are shared.
        let records = [
            start(1, 10),
            read(10, "fixture-a"),
            start(1, 10),
            read(10, "other"),
            start(1, 20),
            read(20, "fixture-b"),
        ];
        let attribution = attribute(&records, &[(0, 10), (1, 20)]);
        assert_eq!(
            attribution,
            Attribution {
                units: vec![vec![], reads(&["fixture-b"])],
                shared: reads(&["fixture-a", "other"]),
                prepared: vec![],
                served: vec![],
            }
        );
    }

    #[test]
    fn a_unit_process_nobody_started_is_shared() {
        let records = [read(10, "fixture-a"), read(0, "unix-access")];
        let attribution = attribute(&records, &[(0, 10)]);
        assert_eq!(
            attribution,
            Attribution {
                units: vec![vec![]],
                shared: reads(&["fixture-a", "unix-access"]),
                prepared: vec![],
                served: vec![],
            }
        );
    }

    #[test]
    fn a_folder_another_unit_listed_is_only_opened_for_this_one() {
        use crate::{
            collections::HashMap,
            session::execute::fingerprint::{DirListing, InferredInput, PathFingerprint, PathRead},
        };

        let folder = RelativePathBuf::new("src").unwrap();
        let file = RelativePathBuf::new("src/a.ts").unwrap();
        let listed = PathFingerprint::Folder(Some(DirListing {
            entries: std::collections::BTreeMap::new(),
            ignored_entries: std::collections::BTreeSet::new(),
        }));
        let input = |fingerprint| InferredInput { fingerprint, may_be_missing: false };
        let all: HashMap<_, _> = [
            (folder.clone(), input(listed.clone())),
            (file, input(PathFingerprint::FileContentHash(1))),
        ]
        .into_iter()
        .collect();
        let opened: HashMap<_, _> =
            std::iter::once((folder.clone(), PathRead { read_dir_entries: false })).collect();
        let listing: HashMap<_, _> =
            std::iter::once((folder.clone(), PathRead { read_dir_entries: true })).collect();

        let expected: HashMap<_, _> =
            std::iter::once((folder.clone(), input(PathFingerprint::Folder(None)))).collect();
        assert_eq!(unit_inputs(&all, &opened), expected);
        let expected: HashMap<_, _> = std::iter::once((folder, input(listed))).collect();
        assert_eq!(unit_inputs(&all, &listing), expected);
    }

    #[test]
    fn units_sharing_a_process_share_its_accesses() {
        let records = [start(1, 10), read(10, "both")];
        let attribution = attribute(&records, &[(0, 10), (1, 10)]);
        assert_eq!(
            attribution,
            Attribution {
                units: vec![reads(&["both"]), reads(&["both"])],
                shared: vec![],
                prepared: vec![],
                served: vec![],
            }
        );
    }
}
