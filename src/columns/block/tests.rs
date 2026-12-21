use super::bits::PADDING;
use super::*;

fn random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}
fn read<const N: usize>(bytes: &[u8]) -> Result<Vec<[u64; N]>, Malformed> {
    let (mut directory, mut rows) = (Directory::new(), Vec::new());
    directory.open(bytes)?;
    for group in 0..directory.groups() {
        directory.unpack(bytes, group, &mut rows)?;
    }
    Ok(rows)
}
/// Sorted rows with columns of several widths, some of them in runs.
fn case(state: &mut u64, count: usize) -> Vec<[u64; 3]> {
    let bits: [u32; 3] = std::array::from_fn(|_| [0, 1, 7, 20, 57, 64][random(state) as usize % 6]);
    let mut rows: Vec<[u64; 3]> = (0..count)
        .map(|_| bits.map(|b| random(state) & 1_u64.unbounded_shl(b).wrapping_sub(1)))
        .collect();
    let run = [1, 3, 40, 500][random(state) as usize % 4];
    for index in 0..count {
        rows[index][1] = rows[index / run * run][1];
    }
    rows.sort_unstable();
    rows
}

#[test]
fn blocks_of_every_shape_read_back() {
    let mut state = 0x9e37_79b9_7f4a_7c15;
    let mut encoder = Encoder::<3>::new();
    for index in 0..1200_usize {
        let count = [1, 2, 127, 128, 129, 130, 1000, BLOCK_ROWS][index % 8];
        let rows = case(&mut state, count);
        let mut bytes = Vec::new();
        encoder.encode(&rows, &mut bytes);
        assert!(read(&bytes).unwrap() == rows, "case {index}");
    }
}

#[test]
fn a_group_is_found_and_read_alone() {
    let mut state = 7;
    let mut encoder = Encoder::<3>::new();
    for index in 0..200_usize {
        let rows = case(&mut state, [1, 128, 129, 3000][index % 4]);
        let mut bytes = Vec::new();
        encoder.encode(&rows, &mut bytes);
        let mut directory = Directory::<3>::new();
        directory.open(&bytes).unwrap();
        for _ in 0..20 {
            let mut wanted = rows[random(&mut state) as usize % rows.len()];
            wanted[2] = wanted[2].wrapping_add(random(&mut state) % 3);
            let group = directory
                .find(&bytes, 0, |row: &[u64; 3]| *row < wanted)
                .unwrap();
            let mut found: Vec<[u64; 3]> = Vec::new();
            directory.unpack(&bytes, group, &mut found).unwrap();
            assert_eq!(found[..], rows[group * GROUP_ROWS..][..found.len()]);
            // The first row that is not smaller is in this group or starts the next.
            let expected = rows.partition_point(|row| *row < wanted);
            let end = (group + 1) * GROUP_ROWS;
            assert!((group * GROUP_ROWS..=end).contains(&expected), "{index}");
        }
    }
}

#[test]
fn damaged_blocks_are_errors_or_other_rows_but_never_panic() {
    let mut state = 99;
    let mut encoder = Encoder::<3>::new();
    for index in 0..300_usize {
        let rows = case(&mut state, [1, 130, 700][index % 3]);
        let mut bytes = Vec::new();
        encoder.encode(&rows, &mut bytes);
        for cut in 0..bytes.len() {
            assert!(
                read::<3>(&bytes[..cut]).is_err(),
                "case {index} cut at {cut}"
            );
        }
        for _ in 0..200 {
            let mut damaged = bytes.clone();
            let at = random(&mut state) as usize % (bytes.len() - PADDING);
            damaged[at] ^= 1 << (random(&mut state) % 8);
            if let Ok(read) = read::<3>(&damaged) {
                assert!(read.len() <= BLOCK_ROWS);
            }
        }
    }
}

#[test]
fn regular_columns_take_almost_no_space() {
    let rows: Vec<[u64; 3]> = (0..BLOCK_ROWS as u64)
        .map(|n| [64, 128, 1000 + 3 * n])
        .collect();
    let mut bytes = Vec::new();
    Encoder::new().encode(&rows, &mut bytes);
    assert!(bytes.len() < 200, "{}", bytes.len());
}
