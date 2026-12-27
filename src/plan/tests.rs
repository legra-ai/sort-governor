//! Exhaustive unit coverage for the pure planner — every branch of the
//! in-memory-vs-external decision and the run-buffer rationing.

use crate::config::SorterConfig;
use crate::plan::kind::SortPlan;
use crate::plan::planner::SortPlanner;
use crate::snapshot::SorterSnapshot;
use crate::spec::SortSpec;

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * 1024 * 1024;

fn plan(spec: &SortSpec, snap: &SorterSnapshot) -> SortPlan {
    SortPlanner::plan(spec, snap, &SorterConfig::default())
}

#[test]
fn small_sort_with_headroom_stays_in_memory() {
    let spec = SortSpec::new(1_000, MIB);
    let snap = SorterSnapshot::new(GIB, 0, 1_000, 0);
    assert_eq!(plan(&spec, &snap), SortPlan::InMemory);
}

#[test]
fn unknown_cardinality_requires_a_bounded_spill_plan() {
    let spec = SortSpec::new(0, 0);
    let snap = SorterSnapshot::new(GIB, 0, 6, 0);
    assert!(
        plan(&spec, &snap).is_external(),
        "unknown input size cannot authorize unbounded in-memory retention"
    );
}

#[test]
fn small_sort_without_headroom_must_spill() {
    // Under the 8 MiB ceiling, but only 2 MiB of memory is available.
    let spec = SortSpec::new(10_000, 4 * MIB);
    let snap = SorterSnapshot::new(2 * MIB, 0, 1_000, 0);
    assert!(plan(&spec, &snap).is_external());
}

#[test]
fn large_sort_with_plentiful_fds_uses_full_fan_in() {
    let spec = SortSpec::new(1_000_000_000, 10 * GIB);
    let snap = SorterSnapshot::new(4 * GIB, 0, 1_000, 0);
    let cfg = SorterConfig::default();
    match SortPlanner::plan(&spec, &snap, &cfg) {
        SortPlan::External {
            run_buffer_bytes,
            max_fan_in,
        } => {
            assert_eq!(max_fan_in, cfg.max_fan_in());
            let buf = run_buffer_bytes as u64;
            assert!(buf >= cfg.min_run_buffer_bytes() && buf <= cfg.max_run_buffer_bytes());
        }
        SortPlan::InMemory => panic!("a 10 GiB sort must spill"),
    }
}

#[test]
fn fd_pressure_raises_the_run_buffer_and_keeps_the_fan_in() {
    // Only 4 usable fds, so the planner spends memory (max run buffer) on
    // fewer runs. A merge holds no file open, so it can still have many.
    let spec = SortSpec::new(1_000_000_000, 10 * GIB);
    let snap = SorterSnapshot::new(2 * GIB, 0, 4, 0);
    let cfg = SorterConfig::default();
    match SortPlanner::plan(&spec, &snap, &cfg) {
        SortPlan::External {
            run_buffer_bytes,
            max_fan_in,
        } => {
            assert_eq!(max_fan_in, cfg.max_fan_in());
            assert_eq!(run_buffer_bytes as u64, cfg.max_run_buffer_bytes());
        }
        SortPlan::InMemory => panic!("must spill"),
    }
}

/// Files are open only while they are read, so neither the free descriptors
/// nor the other sorts make a merge narrower.
#[test]
fn the_fan_in_does_not_depend_on_descriptors_or_other_sorts() {
    let spec = SortSpec::new(0, 0);
    for (descriptors, sorts) in [(1_000, 0), (1_000, 15), (32, 5), (1, 0), (0, 40)] {
        let snap = SorterSnapshot::new(4 * GIB, 0, descriptors, sorts);
        match plan(&spec, &snap) {
            SortPlan::External { max_fan_in, .. } => {
                assert_eq!(max_fan_in, SorterConfig::default().max_fan_in());
            }
            SortPlan::InMemory => panic!("must spill"),
        }
    }
}

#[test]
fn run_buffer_clamps_to_the_floor() {
    // Forced external but tiny: the two-pass target is well under the floor.
    let spec = SortSpec::new(10_000, 4 * MIB);
    let snap = SorterSnapshot::new(2 * MIB, 0, 1_000, 0);
    let cfg = SorterConfig::default();
    match SortPlanner::plan(&spec, &snap, &cfg) {
        SortPlan::External {
            run_buffer_bytes, ..
        } => assert_eq!(run_buffer_bytes as u64, cfg.min_run_buffer_bytes()),
        SortPlan::InMemory => panic!("must spill"),
    }
}

#[test]
fn run_buffer_is_capped_by_available_memory() {
    // A small share of the descriptors wants a 256 MiB buffer, but only 50 MiB is
    // available.
    let spec = SortSpec::new(1_000_000_000, 10 * GIB);
    let snap = SorterSnapshot::new(50 * MIB, 0, 4, 0);
    let cfg = SorterConfig::default();
    match SortPlanner::plan(&spec, &snap, &cfg) {
        SortPlan::External {
            run_buffer_bytes,
            max_fan_in,
        } => {
            assert_eq!(max_fan_in, cfg.max_fan_in());
            assert_eq!(run_buffer_bytes as u64, 50 * MIB);
        }
        SortPlan::InMemory => panic!("must spill"),
    }
}

#[test]
fn from_fd_limit_caps_fan_in_below_the_limit() {
    // A 256-fd process: (256 - 96) / 8 = 20.
    let cfg = SorterConfig::from_fd_limit(256);
    assert_eq!(cfg.max_fan_in(), 20);
    let spec = SortSpec::new(1_000_000_000, 10 * GIB);
    let snap = SorterSnapshot::new(4 * GIB, 0, 1_000, 0);
    match SortPlanner::plan(&spec, &snap, &cfg) {
        SortPlan::External { max_fan_in, .. } => assert!(max_fan_in <= 20),
        SortPlan::InMemory => panic!("must spill"),
    }
}

#[test]
fn unknown_size_run_buffer_grows_with_free_memory_and_shares_it() {
    let run_buffer = |snap: &SorterSnapshot| match plan(&SortSpec::new(0, 0), snap) {
        SortPlan::External {
            run_buffer_bytes, ..
        } => run_buffer_bytes as u64,
        SortPlan::InMemory => panic!("unknown size always spills"),
    };
    assert_eq!(run_buffer(&SorterSnapshot::new(GIB, 0, 1_000, 0)), GIB / 8);
    assert_eq!(
        run_buffer(&SorterSnapshot::new(GIB, 0, 1_000, 3)),
        GIB / 32,
        "concurrent external sorts share free memory"
    );
    assert_eq!(
        run_buffer(&SorterSnapshot::new(4 * MIB, 0, 1_000, 0)),
        MIB,
        "small pools keep the configured minimum run"
    );
}
