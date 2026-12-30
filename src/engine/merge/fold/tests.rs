//! Which runs a fold merges, and how much it rewrites.

use std::path::PathBuf;

use super::next_group;
use crate::engine::run::{
    RowFile,
    SpilledRun,
};

/// Fold `count` original runs to `width`; returns the size of each group
/// and the original runs rewritten in all.
fn fold(count: usize, width: usize) -> (Vec<usize>, u64) {
    let mut runs: Vec<SpilledRun> = (0..count)
        .map(|_| SpilledRun::spilled(RowFile::unwritten(PathBuf::new())))
        .collect();
    let (mut sizes, mut rewritten) = (Vec::new(), 0);
    while let Some(group) = next_group(&runs, width) {
        assert!(group.len() >= 2 && group.len() <= width);
        sizes.push(group.len());
        rewritten += SpilledRun::originals(&runs[group.clone()]);
        let merged = SpilledRun::merged(RowFile::unwritten(PathBuf::new()), &runs[group.clone()]);
        runs.splice(group, [merged]);
    }
    assert!(runs.len() <= width);
    assert_eq!(SpilledRun::originals(&runs), count as u64);
    (sizes, rewritten)
}

#[test]
fn runs_that_fit_the_final_merge_are_not_folded() {
    for width in [2, 16, 32, 64] {
        assert_eq!(fold(1, width), (vec![], 0));
        assert_eq!(fold(width, width), (vec![], 0));
    }
}

#[test]
fn a_fold_merges_no_more_than_the_excess_requires() {
    assert_eq!(fold(33, 32), (vec![2], 2));
    assert_eq!(fold(40, 32), (vec![9], 9));
    assert_eq!(fold(63, 32), (vec![32], 32));
    assert_eq!(fold(64, 32), (vec![2, 32], 34));
}

#[test]
fn a_narrow_fold_rewrites_every_run_a_logarithmic_number_of_times() {
    // Pairs, fours, eights, sixteens and two halves: five levels.
    assert_eq!(fold(64, 2).1, 5 * 64);
    assert_eq!(fold(64, 4).1, 2 * 64);
    assert_eq!(fold(64, 8).1, 64);
}
