//! Compares a [`SortSession`] with a [`ColumnSession`] on rows of three
//! integers.
//!
//! `cargo run --release --example fixed_width -- ROWS BUFFER_MIB WORKERS`, with
//! a buffer of 0 for a plan that stays in memory.

use std::time::Instant;

use futures_util::StreamExt;
use sort_governor::{
    ColumnSession,
    SortPlan,
    SortSession,
    SorterError,
};

type Row = [u64; 3];
const MEMORY: u64 = 32 << 30;

/// Rows such as a table with a few properties of many subjects has.
fn rows(count: usize) -> Vec<Row> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let subjects = count as u64 / 5 + 1;
    let mut next = |limit: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % limit
    };
    (0..count)
        .map(|_| [next(40), next(subjects / 3 + 1), next(subjects)])
        .collect()
}

#[tokio::main]
async fn main() -> Result<(), SorterError> {
    let mut arguments = std::env::args().skip(1);
    let mut number = |default: usize| {
        arguments
            .next()
            .and_then(|n| n.parse().ok())
            .unwrap_or(default)
    };
    let (count, buffer, workers) = (number(1_000_000), number(0), number(8));
    let plan = match buffer << 20 {
        0 => SortPlan::InMemory,
        run_buffer_bytes => SortPlan::External {
            run_buffer_bytes,
            max_fan_in: 16,
        },
    };
    let input = rows(count);
    let scratch = tempfile::tempdir().expect("a scratch directory");
    println!("{count} rows, {plan:?}, {workers} workers");

    let started = Instant::now();
    let session = SortSession::<Row, ()>::with_temp_dir(plan, scratch.path(), true);
    let mut session = session.with_memory_limit_bytes(MEMORY);
    for row in &input {
        session.push(*row, ()).await?;
    }
    let mut output = session.finish().await?;
    let mut distinct = 0_u64;
    while let Some(row) = output.next().await {
        row?;
        distinct += 1;
    }
    println!(
        "SortSession    {distinct} distinct rows in {:?}",
        started.elapsed()
    );

    for workers in [1, workers] {
        let started = Instant::now();
        let session = ColumnSession::<Row, 3>::with_temp_dir(plan, scratch.path(), MEMORY);
        let mut session = session.distinct().with_workers(workers);
        session.extend(&input).await?;
        let run = session.finish().await?;
        let sorted = started.elapsed();
        let mut cursor = run.cursor();
        let mut distinct = 0;
        while let Some(rows) = cursor.next().await? {
            distinct += rows.len();
        }
        println!(
            "ColumnSession  {distinct} distinct rows in {sorted:?} on {workers} workers, read in {:?}, {} bytes",
            started.elapsed() - sorted,
            run.encoded_bytes(),
        );
    }
    Ok(())
}
