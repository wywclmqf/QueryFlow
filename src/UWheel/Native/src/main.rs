use std::io::{self, BufReader, BufWriter, Read, Write};
use uwheel::{Aggregator, Conf, Entry, HawConf, RetentionPolicy, RwWheel, WheelRange};

const TICK_MS: u64 = 1000;
const PROTOCOL_ID: &[u8; 4] = b"UWHL";

/// Counts rows and sums signed integer values in the same wheel slot.
#[derive(Clone, Debug, Default)]
struct CountAndSum;

impl Aggregator for CountAndSum {
    const IDENTITY: (u64, i64) = (0, 0);
    type Input = i32;
    type MutablePartialAggregate = (u64, i64);
    type PartialAggregate = (u64, i64);
    type Aggregate = (u64, i64);

    fn lift(input: i32) -> (u64, i64) {
        (1, i64::from(input))
    }

    fn combine_mutable(total: &mut (u64, i64), input: i32) {
        total.0 += 1;
        total.1 += i64::from(input);
    }

    fn freeze(total: (u64, i64)) -> (u64, i64) {
        total
    }

    fn combine(left: (u64, i64), right: (u64, i64)) -> (u64, i64) {
        (left.0 + right.0, left.1 + right.1)
    }

    fn lower(total: (u64, i64)) -> (u64, i64) {
        total
    }
}

fn main() -> io::Result<()> {
    let mut input = BufReader::new(io::stdin().lock());
    let mut output = BufWriter::new(io::stdout().lock());
    let history = HawConf::default().with_retention_policy(RetentionPolicy::Keep);
    let mut wheel = RwWheel::<CountAndSum>::with_conf(Conf::default().with_haw_conf(history));

    output.write_all(PROTOCOL_ID)?;
    output.flush()?;
    let mut command = [0];
    while input.read(&mut command)? != 0 {
        match command[0] {
            b'I' => {
                let time = read_u64(&mut input)?;
                let mut value = [0; 4];
                input.read_exact(&mut value)?;
                let second = time / TICK_MS * TICK_MS;
                advance(&mut wheel, second)?;
                wheel.insert(Entry::new(i32::from_be_bytes(value), time));
            }
            b'Q' => {
                let start = read_u64(&mut input)?;
                let end = read_u64(&mut input)?;
                if start > end || start % TICK_MS != 0 || end % TICK_MS != 0 {
                    return Err(invalid("range must use complete seconds"));
                }
                advance(&mut wheel, end)?;
                // The upstream planner can clip a request to the retained history.
                // Only advertise a hit if it can cover the full requested range.
                let elapsed = wheel.read().current_time_in_cycle().whole_milliseconds() as u64;
                let oldest = end.saturating_sub(elapsed);
                let result = if oldest <= start && start < end {
                    wheel.read().combine_range(WheelRange::new_unchecked(start, end))
                } else {
                    None
                };
                let (count, sum) = result.unwrap_or_default();
                output.write_all(&[u8::from(result.is_some())])?;
                output.write_all(&count.to_be_bytes())?;
                output.write_all(&sum.to_be_bytes())?;
                output.write_all(&(wheel.read().len() as u64).to_be_bytes())?;
                output.write_all(&(wheel.size_bytes() as u64).to_be_bytes())?;
                output.flush()?;
            }
            _ => return Err(invalid("unknown wheel command")),
        }
    }
    Ok(())
}

fn advance(wheel: &mut RwWheel<CountAndSum>, time: u64) -> io::Result<()> {
    if time < wheel.watermark() {
        return Err(invalid("wheel time moved backwards"));
    }
    if time > wheel.watermark() {
        wheel.advance_to(time);
    }
    Ok(())
}

fn read_u64(input: &mut impl Read) -> io::Result<u64> {
    let mut bytes = [0; 8];
    input.read_exact(&mut bytes)?;
    Ok(u64::from_be_bytes(bytes))
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
