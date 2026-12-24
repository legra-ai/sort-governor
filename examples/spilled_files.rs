//! Times a sort that spills an exact number of files.
//!
//! `cargo run --release --example spilled_files -- FILES FAN_IN BUFFER_MIB`
//! prints the time until the last push, until the first row and until the last
//! row, and a checksum of the rows in their order.

use std::time::Instant;

use futures_util::StreamExt;
use sort_governor::{
    SortPlan,
    SortSession,
    SorterError,
};

/// Two 16-byte identifiers, as an index of graph data has.
type Key = (u128, u128);
/// What a row of this example counts for in the run buffer.
const RETAINED_BYTES: usize = 256;

#[tokio::main]
async fn main() -> Result<(), SorterError> {
    let mut arguments = std::env::args().skip(1);
    let mut number = |default: usize| {
        arguments
            .next()
            .and_then(|n| n.parse().ok())
            .unwrap_or(default)
    };
    let (files, fan_in, buffer) = (number(17), number(32), number(32) << 20);
    let plan = SortPlan::External {
        run_buffer_bytes: buffer,
        max_fan_in: u32::try_from(fan_in).unwrap_or(u32::MAX),
    };
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let mut session = SortSession::<Key, String>::with_temp_dir(plan, scratch.path(), false);

    let rows = files * (buffer / RETAINED_BYTES);
    let started = Instant::now();
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    for row in 0..rows {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let key = (u128::from(state % 1_000_003), u128::from(state >> 32));
        let value = format!("{row:012} {}", "v".repeat(48));
        session.push_with_size(key, value, RETAINED_BYTES).await?;
    }
    let pushed = started.elapsed();
    let mut output = session.finish().await?;
    let (mut count, mut checksum, mut first) = (0_usize, 0_u64, None);
    while let Some(value) = output.next().await {
        first.get_or_insert_with(|| started.elapsed());
        for byte in &value?.as_bytes()[..12] {
            checksum = (checksum ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3);
        }
        count += 1;
    }
    assert_eq!(count, rows, "every row comes back");
    println!(
        "{files} files, {rows} rows: pushed {:.2} s, first row {:.2} s, last row {:.2} s, order {checksum:016x}",
        pushed.as_secs_f64(),
        first.unwrap_or_default().as_secs_f64(),
        started.elapsed().as_secs_f64(),
    );
    Ok(())
}
