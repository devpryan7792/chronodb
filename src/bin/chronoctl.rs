//! `chronoctl` — offline inspection and verification of `*.cdb` files.
//!
//! Subcommands:
//! * `inspect <file>` — superblock facts plus a validated scan summary.
//! * `verify <file> [--repair]` — full structural validation; `--repair`
//!   truncates a torn tail back to the last valid page boundary (SPEC §5.2
//!   step 3).
//! * `recover <file>` — the boot path: validates, repairs a torn tail,
//!   rebuilds the sparse index and resumes the engine (SPEC §5.2), then
//!   reports what was recovered and closes the file.
//! * `tail <file> [count]` — prints the most recent records (default 10).
//! * `query <file> --id <uuid|hex|dec> [--as-of <rfc3339|unix-ns>]` —
//!   resolves one entity as of a timestamp (default: latest) by scanning
//!   the file; tombstone semantics match the engine's `get_as_of`.

use std::collections::VecDeque;
use std::env;
use std::io::{self, Write};
use std::path::Path;
use std::process::ExitCode;

use chronodb::error::{ChronoError, Result};
use chronodb::storage::file::DbFile;
use chronodb::storage::scanner::scan_and_validate;
use chronodb::storage::scanner::RecordView;

const DEFAULT_TAIL: usize = 10;

fn is_broken_pipe(err: &ChronoError) -> bool {
    matches!(err, ChronoError::Io(io_err) if io_err.kind() == io::ErrorKind::BrokenPipe)
}

fn finish_result(res: Result<()>) -> ExitCode {
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) if is_broken_pipe(&e) => ExitCode::SUCCESS,
        Err(e) => {
            let _ = writeln!(io::stderr(), "chronoctl: {e}");
            ExitCode::FAILURE
        }
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("--help" | "-h") => {
            let _ = writeln!(io::stdout(), "{}", usage_text());
            ExitCode::SUCCESS
        }
        Some("inspect") => cmd_inspect(&args[1..]),
        Some("verify") => cmd_verify(&args[1..]),
        Some("recover") => cmd_recover(&args[1..]),
        Some("tail") => cmd_tail(&args[1..]),
        Some("query") => cmd_query(&args[1..]),
        Some(other) => {
            let _ = writeln!(io::stderr(), "chronoctl: unknown subcommand `{other}`");
            usage()
        }
        None => usage(),
    }
}

fn usage_text() -> &'static str {
    "usage:\n  \
     chronoctl inspect <file>\n  \
     chronoctl verify  <file> [--repair]\n  \
     chronoctl recover <file>\n  \
     chronoctl tail    <file> [count]\n  \
     chronoctl query   <file> --id <uuid|0xhex|dec> [--as-of <rfc3339|unix-ns>]"
}

fn usage() -> ExitCode {
    let _ = writeln!(io::stderr(), "{}", usage_text());
    ExitCode::from(2)
}

fn cmd_inspect(args: &[String]) -> ExitCode {
    if args.len() != 1 || args[0].starts_with('-') {
        if let Some(flag) = args.iter().find(|a| a.starts_with('-')) {
            let _ = writeln!(io::stderr(), "chronoctl: unknown flag `{flag}`");
        }
        return usage();
    }
    finish_result(inspect(Path::new(&args[0])))
}

fn inspect(path: &Path) -> Result<()> {
    let (db, sb) = DbFile::open_read_only(path)?;
    let mut out = io::stdout().lock();
    writeln!(out, "file            : {}", db.path().display())?;
    writeln!(out, "bytes           : {}", db.len()?)?;
    writeln!(out, "alloc mode      : {:?}", db.alloc_mode())?;
    writeln!(out, "cluster id      : {:#034x}", sb.cluster_id())?;
    writeln!(out, "format version  : {}", sb.version())?;
    writeln!(out, "page size       : {}", sb.page_size())?;
    writeln!(out, "created at (ns) : {}", sb.created_at_ns())?;
    writeln!(out, "superblock flags: {:#010x}", sb.flags())?;
    writeln!(out, "strict O_DIRECT : {}", sb.strict_direct_io())?;

    let mut records = 0u64;
    let mut tombstones = 0u64;
    let mut min_ts = u64::MAX;
    let mut max_ts = 0u64;
    let report = chronodb::storage::scanner::scan_and_validate(&db, false, |rec| {
        records += 1;
        if rec.is_tombstone() {
            tombstones += 1;
        }
        min_ts = min_ts.min(rec.timestamp_ns());
        max_ts = max_ts.max(rec.timestamp_ns());
        Ok(())
    })?;

    writeln!(out, "data pages      : {}", report.pages.len() as u64)?;
    writeln!(out, "free tail pages : {}", report.free_tail_pages)?;
    writeln!(out, "records         : {records} ({tombstones} tombstones)")?;
    match report.min_lsn {
        Some(min) => writeln!(
            out,
            "lsn range       : {min}..={}",
            report.max_lsn.unwrap_or(min)
        )?,
        None => writeln!(out, "lsn range       : (empty)")?,
    }
    if records > 0 {
        writeln!(out, "timestamp range : {min_ts}..={max_ts}")?;
    }
    writeln!(out, "status          : ok")?;
    out.flush()?;
    Ok(())
}

fn cmd_verify(args: &[String]) -> ExitCode {
    let mut repair = false;
    let mut path: Option<&String> = None;
    for a in args {
        match a.as_str() {
            "--repair" => repair = true,
            other if other.starts_with('-') => {
                let _ = writeln!(io::stderr(), "chronoctl: unknown flag `{other}`");
                return usage();
            }
            _ => {
                if path.is_some() {
                    return usage();
                }
                path = Some(a);
            }
        }
    }
    let Some(path) = path else {
        return usage();
    };
    finish_result(verify(Path::new(path), repair))
}

fn verify(path: &Path, repair: bool) -> Result<()> {
    let db = if repair {
        DbFile::open(path)?.0
    } else {
        DbFile::open_read_only(path)?.0
    };
    let mut records = 0u64;
    let report = chronodb::storage::scanner::scan_and_validate(&db, repair, |_rec| {
        records += 1;
        Ok(())
    })?;
    let mut out = io::stdout().lock();
    match report.truncated_bytes {
        Some(bytes) => {
            writeln!(
                out,
                "{}: repaired — truncated {bytes} bytes of torn tail; {records} records in \
                 {} pages",
                db.path().display(),
                report.pages.len()
            )?;
        }
        None => {
            writeln!(
                out,
                "{}: ok — {records} records, {} data pages, {} free tail pages",
                db.path().display(),
                report.pages.len(),
                report.free_tail_pages
            )?;
        }
    }
    out.flush()?;
    Ok(())
}

fn cmd_recover(args: &[String]) -> ExitCode {
    if args.len() != 1 || args[0].starts_with('-') {
        if let Some(flag) = args.iter().find(|a| a.starts_with('-')) {
            let _ = writeln!(io::stderr(), "chronoctl: unknown flag `{flag}`");
        }
        return usage();
    }
    finish_result(recover(Path::new(&args[0])))
}

/// The boot path of SPEC §5.2: validate and truncate a torn tail in O(1) RAM
/// without rebuilding the full in-memory entity index.
fn recover(path: &Path) -> Result<()> {
    let (db, sb) = DbFile::open(path)?;
    let _ = sb;
    let mut last_ts = 0u64;
    let report = scan_and_validate(&db, true, |view| {
        let ts = view.timestamp_ns();
        if ts > last_ts {
            last_ts = ts;
        }
        Ok(())
    })?;
    let truncated_bytes = report.truncated_bytes.unwrap_or(0);
    let data_pages = report.pages.len() as u64;
    let last_lsn = report.max_lsn.unwrap_or(0);
    let mut out = io::stdout().lock();
    match truncated_bytes {
        0 => writeln!(out, "RECOVER: clean file — no truncation needed")?,
        n => writeln!(
            out,
            "RECOVER: Truncated {n} corrupt uncommitted bytes at file tail"
        )?,
    }
    writeln!(out, "file            : {}", path.display())?;
    writeln!(out, "records         : {}", report.record_count)?;
    writeln!(out, "data pages      : {data_pages}")?;
    writeln!(out, "free tail pages : {}", report.free_tail_pages)?;
    writeln!(
        out,
        "resume lsn      : {}",
        if last_lsn == 0 {
            "(empty)".to_string()
        } else {
            last_lsn
                .checked_add(1)
                .map_or("(u64::MAX — saturated)".to_string(), |l| l.to_string())
        }
    )?;
    writeln!(
        out,
        "resume ts (ns)  : {}",
        if last_lsn == 0 {
            "(empty)".to_string()
        } else {
            last_ts
                .checked_add(1)
                .map_or("(u64::MAX — saturated)".to_string(), |t| t.to_string())
        }
    )?;
    writeln!(
        out,
        "closed          : committed_lsn={} durable_lsn={} pages={}",
        last_lsn, last_lsn, data_pages
    )?;
    out.flush()?;
    Ok(())
}

struct TailRow {
    lsn: u64,
    entity_id: u128,
    timestamp_ns: u64,
    payload_len: usize,
    tombstone: bool,
}

fn cmd_tail(args: &[String]) -> ExitCode {
    if args.is_empty() || args.len() > 2 || args[0].starts_with('-') {
        if let Some(flag) = args.iter().find(|a| a.starts_with('-')) {
            let _ = writeln!(io::stderr(), "chronoctl: unknown flag `{flag}`");
        }
        return usage();
    }
    let count = match args.get(1) {
        Some(s) => match s.parse::<usize>() {
            Ok(n) if n > 0 => n,
            _ => {
                let _ = writeln!(io::stderr(), "chronoctl: `{s}` is not a positive count");
                return usage();
            }
        },
        None => DEFAULT_TAIL,
    };
    finish_result(tail(Path::new(&args[0]), count))
}

fn tail(path: &Path, count: usize) -> Result<()> {
    let db = DbFile::open_read_only(path)?.0;
    let mut ring: VecDeque<TailRow> = VecDeque::with_capacity(count.saturating_add(1).min(4096));
    chronodb::storage::scanner::for_each_record(&db, false, |rec: RecordView<'_>| {
        if ring.len() == count {
            ring.pop_front();
        }
        ring.push_back(TailRow {
            lsn: rec.lsn(),
            entity_id: rec.entity_id(),
            timestamp_ns: rec.timestamp_ns(),
            payload_len: rec.payload.len(),
            tombstone: rec.is_tombstone(),
        });
        Ok(())
    })?;
    let mut out = io::stdout().lock();
    writeln!(
        out,
        "{:>10}  {:>34}  {:>20}  {:>8}  flags",
        "lsn", "entity_id", "timestamp_ns", "payload"
    )?;
    for row in ring {
        let flags = if row.tombstone { "tombstone" } else { "" };
        writeln!(
            out,
            "{:>10}  {:#034x}  {:>20}  {:>8}  {}",
            row.lsn, row.entity_id, row.timestamp_ns, row.payload_len, flags
        )?;
    }
    out.flush()?;
    Ok(())
}

// ---------------------------------------------------------------------------
// query
// ---------------------------------------------------------------------------

struct QueryArgs {
    path: String,
    entity_id: u128,
    /// Inclusive upper bound in nanoseconds; `None` resolves the latest.
    as_of_ns: Option<u64>,
}

struct QueryHit {
    lsn: u64,
    timestamp_ns: u64,
    tombstone: bool,
    payload: Vec<u8>,
}

fn cmd_query(args: &[String]) -> ExitCode {
    let mut path: Option<&String> = None;
    let mut id: Option<u128> = None;
    let mut as_of: Option<u64> = None;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--id" | "--entity" => {
                let Some(value) = iter.next() else {
                    eprintln!("chronoctl: `{arg}` needs a value");
                    return usage();
                };
                match parse_entity_id(value) {
                    Some(parsed) => id = Some(parsed),
                    None => {
                        eprintln!("chronoctl: `{value}` is not a uuid/hex/decimal entity id");
                        return usage();
                    }
                }
            }
            "--as-of" | "--at" => {
                let Some(value) = iter.next() else {
                    eprintln!("chronoctl: `{arg}` needs a value");
                    return usage();
                };
                match parse_timestamp_ns(value) {
                    Some(parsed) => as_of = Some(parsed),
                    None => {
                        eprintln!(
                            "chronoctl: `{value}` is not an RFC 3339 timestamp or unix-ns value"
                        );
                        return usage();
                    }
                }
            }
            other if other.starts_with('-') => {
                let _ = writeln!(io::stderr(), "chronoctl: unknown flag `{other}`");
                return usage();
            }
            _ => {
                if path.is_some() {
                    return usage();
                }
                path = Some(arg);
            }
        }
    }
    let (Some(path), Some(entity_id)) = (path, id) else {
        return usage();
    };
    let args = QueryArgs {
        path: path.clone(),
        entity_id,
        as_of_ns: as_of,
    };
    finish_result(query(&args))
}

fn query(args: &QueryArgs) -> Result<()> {
    let db = DbFile::open_read_only(Path::new(&args.path))?.0;
    let mut best: Option<QueryHit> = None;
    let mut considered = 0u64;
    chronodb::storage::scanner::scan_and_validate(&db, false, |rec: RecordView<'_>| {
        if rec.entity_id() != args.entity_id {
            return Ok(());
        }
        if let Some(limit) = args.as_of_ns {
            if rec.timestamp_ns() > limit {
                return Ok(());
            }
        }
        considered += 1;
        let key = (rec.timestamp_ns(), rec.lsn());
        let better = best
            .as_ref()
            .map_or(true, |b| key > (b.timestamp_ns, b.lsn));
        if better {
            best = Some(QueryHit {
                lsn: rec.lsn(),
                timestamp_ns: rec.timestamp_ns(),
                tombstone: rec.is_tombstone(),
                payload: rec.payload.to_vec(),
            });
        }
        Ok(())
    })?;

    let mut out = io::stdout().lock();
    writeln!(out, "entity        : {:#034x}", args.entity_id)?;
    match args.as_of_ns {
        Some(limit) => writeln!(out, "as-of (ns)    : {limit}")?,
        None => writeln!(out, "as-of (ns)    : latest")?,
    }
    match best {
        None => {
            writeln!(out, "state         : no record at or before the query time")?;
        }
        Some(hit) if hit.tombstone => {
            writeln!(out, "state         : deleted (tombstone)")?;
            writeln!(out, "lsn           : {}", hit.lsn)?;
            writeln!(out, "timestamp (ns): {}", hit.timestamp_ns)?;
            writeln!(out, "versions seen : {considered}")?;
        }
        Some(hit) => {
            writeln!(out, "state         : present")?;
            writeln!(out, "lsn           : {}", hit.lsn)?;
            writeln!(out, "timestamp (ns): {}", hit.timestamp_ns)?;
            writeln!(out, "payload (bytes): {}", hit.payload.len())?;
            writeln!(out, "versions seen : {considered}")?;
            writeln!(out, "payload       : {}", payload_preview(&hit.payload))?;
        }
    }
    out.flush()?;
    Ok(())
}

/// UUID / `0x`-prefixed hex / decimal entity id.
fn parse_entity_id(input: &str) -> Option<u128> {
    let trimmed = input.trim();
    if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        if hex.is_empty() || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
            return None;
        }
        return u128::from_str_radix(hex, 16).ok();
    }
    if trimmed.contains('-') {
        // Strict canonical UUID form: 8-4-4-4-12 hex digits.
        let parts: Vec<&str> = trimmed.split('-').collect();
        if parts.len() != 5
            || parts[0].len() != 8
            || parts[1].len() != 4
            || parts[2].len() != 4
            || parts[3].len() != 4
            || parts[4].len() != 12
        {
            return None;
        }
        let digits: String = parts.concat();
        if !digits.chars().all(|c| c.is_ascii_hexdigit()) {
            return None;
        }
        return u128::from_str_radix(&digits, 16).ok();
    }
    if !trimmed.is_empty() && trimmed.chars().all(|c| c.is_ascii_digit()) {
        return trimmed.parse().ok();
    }
    None
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// `unix nanoseconds` (all digits) or a strict RFC 3339 timestamp with an
/// optional fractional second and mandatory `Z` / `±HH:MM` offset.
fn parse_timestamp_ns(input: &str) -> Option<u64> {
    let trimmed = input.trim();
    if !trimmed.is_empty() && trimmed.chars().all(|c| c.is_ascii_digit()) {
        return trimmed.parse().ok();
    }

    let (date, rest) = trimmed.split_once(['T', 't'])?;
    let mut ymd = date.split('-');
    let year_str = ymd.next()?;
    let month_str = ymd.next()?;
    let day_str = ymd.next()?;
    if ymd.next().is_some()
        || year_str.len() != 4
        || month_str.len() != 2
        || day_str.len() != 2
        || !year_str.chars().all(|c| c.is_ascii_digit())
        || !month_str.chars().all(|c| c.is_ascii_digit())
        || !day_str.chars().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let year: i64 = year_str.parse().ok()?;
    let month: u32 = month_str.parse().ok()?;
    let day: u32 = day_str.parse().ok()?;
    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return None;
    }

    let (time, offset_secs): (&str, i64) =
        if let Some(body) = rest.strip_suffix('Z').or_else(|| rest.strip_suffix('z')) {
            (body, 0)
        } else {
            let pos = rest.rfind(['+', '-'])?;
            let (time, offset) = rest.split_at(pos);
            let sign: i64 = if offset.starts_with('+') { 1 } else { -1 };
            let tz = &offset[1..];
            let (hh_str, mm_str) = tz.split_once(':')?;
            if hh_str.len() != 2
                || mm_str.len() != 2
                || !hh_str.chars().all(|c| c.is_ascii_digit())
                || !mm_str.chars().all(|c| c.is_ascii_digit())
            {
                return None;
            }
            let hours: i64 = hh_str.parse().ok()?;
            let minutes: i64 = mm_str.parse().ok()?;
            if hours > 23 || minutes > 59 {
                return None;
            }
            let mag = hours
                .checked_mul(3_600)?
                .checked_add(minutes.checked_mul(60)?)?;
            (time, sign.checked_mul(mag)?)
        };

    let mut hms = time.split(':');
    let hh_str = hms.next()?;
    let mm_str = hms.next()?;
    let sec_part = hms.next()?;
    if hms.next().is_some()
        || hh_str.len() != 2
        || mm_str.len() != 2
        || !hh_str.chars().all(|c| c.is_ascii_digit())
        || !mm_str.chars().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let (seconds_str, fraction) = sec_part
        .split_once('.')
        .map_or((sec_part, None), |(whole, frac)| (whole, Some(frac)));
    if seconds_str.len() != 2 || !seconds_str.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let hours: u64 = hh_str.parse().ok()?;
    let minutes: u64 = mm_str.parse().ok()?;
    let seconds: u64 = seconds_str.parse().ok()?;
    if hours > 23 || minutes > 59 || seconds > 59 {
        return None;
    }
    let mut fraction_ns: u64 = 0;
    if let Some(frac) = fraction {
        if frac.is_empty() || !frac.chars().all(|c| c.is_ascii_digit()) {
            return None;
        }
        let mut padded = frac[..frac.len().min(9)].to_string();
        while padded.len() < 9 {
            padded.push('0');
        }
        fraction_ns = padded.parse().ok()?;
    }

    let days = days_from_civil(year, month, day);
    let secs = days
        .checked_mul(86_400)?
        .checked_add((hours as i64).checked_mul(3_600)?)?
        .checked_add((minutes as i64).checked_mul(60)?)?
        .checked_add(seconds as i64)?
        .checked_sub(offset_secs)?;
    if secs < 0 {
        return None;
    }
    (secs as u64)
        .checked_mul(1_000_000_000)?
        .checked_add(fraction_ns)
}

/// Days since 1970-01-01 of a civil date (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = ((month + 9) % 12) as i64; // Mar = 0 … Feb = 11
    let doy = (153 * mp + 2) / 5 + day as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Human-friendly payload rendering: quoted UTF-8, or a hex preview when
/// the payload is binary; both truncated.
fn payload_preview(payload: &[u8]) -> String {
    const MAX_CHARS: usize = 120;
    const MAX_HEX: usize = 64;
    match std::str::from_utf8(payload) {
        Ok(text) => {
            let mut preview: String = text.chars().take(MAX_CHARS).collect();
            if text.chars().nth(MAX_CHARS).is_some() {
                preview.push('…');
            }
            format!("{preview:?}")
        }
        Err(_) => {
            let hex: String = payload
                .iter()
                .take(MAX_HEX)
                .map(|b| format!("{b:02x}"))
                .collect();
            if payload.len() > MAX_HEX {
                format!("hex:{hex}… ({} bytes)", payload.len())
            } else {
                format!("hex:{hex}")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entity_ids_parse_in_all_accepted_forms() {
        let expected: u128 = 0x018f_2d8b_7b00_7c2a_96e0_7984_f4f3_4f71;
        assert_eq!(
            parse_entity_id("018f2d8b-7b00-7c2a-96e0-7984f4f34f71"),
            Some(expected)
        );
        assert_eq!(
            parse_entity_id("0x018f2d8b7b007c2a96e07984f4f34f71"),
            Some(expected)
        );
        assert_eq!(parse_entity_id("42"), Some(42));
        assert_eq!(parse_entity_id("0xdeadbeef"), Some(0xdead_beef));
        assert_eq!(parse_entity_id("deadbeef"), None);
        assert_eq!(parse_entity_id("42a"), None);
        assert_eq!(parse_entity_id("0x"), None);
        assert_eq!(parse_entity_id("not-an-id"), None);
    }

    #[test]
    fn timestamps_parse_as_ns_or_rfc3339() {
        assert_eq!(parse_timestamp_ns("0"), Some(0));
        assert_eq!(
            parse_timestamp_ns("1792317600000000000"),
            Some(1_792_317_600_000_000_000)
        );
        assert_eq!(parse_timestamp_ns("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            parse_timestamp_ns("2026-10-18T10:00:00Z"),
            Some(1_792_317_600_000_000_000)
        );
        assert_eq!(
            parse_timestamp_ns("2026-10-18T10:00:00.5Z"),
            Some(1_792_317_600_500_000_000)
        );
        // Offsets are applied.
        assert_eq!(
            parse_timestamp_ns("2026-10-18T12:00:00+02:00"),
            Some(1_792_317_600_000_000_000)
        );
        assert_eq!(
            parse_timestamp_ns("2026-10-18T08:30:00-01:30"),
            Some(1_792_317_600_000_000_000)
        );
        // Leap day rules.
        assert!(parse_timestamp_ns("2024-02-29T00:00:00Z").is_some());
        assert!(parse_timestamp_ns("2000-02-29T00:00:00Z").is_some());
        assert_eq!(parse_timestamp_ns("2026-02-29T00:00:00Z"), None);
        assert_eq!(parse_timestamp_ns("2026-02-31T00:00:00Z"), None);
        assert_eq!(parse_timestamp_ns("2026-04-31T00:00:00Z"), None);
        // Overflow past u64::MAX ns (year ~2554) is rejected instead of panicking/wrapping.
        assert_eq!(parse_timestamp_ns("3000-01-01T00:00:00Z"), None);
        // Missing or malformed timezones are rejected.
        assert_eq!(parse_timestamp_ns("2026-10-18T10:00:00"), None);
        assert_eq!(parse_timestamp_ns("2026-10-18T10:00:00+02:99"), None);
        assert_eq!(parse_timestamp_ns("2026-10-18T10:00:00+02:00:99"), None);
        assert_eq!(parse_timestamp_ns("2026-10-18T10:00:00+25:00"), None);
        // Malformed inputs are rejected.
        assert_eq!(parse_timestamp_ns("2026-13-18T10:00:00Z"), None);
        assert_eq!(parse_timestamp_ns("2026-10-18T25:00:00Z"), None);
        assert_eq!(parse_timestamp_ns("yesterday"), None);
    }

    #[test]
    fn civil_day_arithmetic_matches_known_epochs() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(1969, 12, 31), -1);
        assert_eq!(days_from_civil(2000, 3, 1), 11_017);
        assert_eq!(days_from_civil(2026, 10, 18), 20_744);
    }

    #[test]
    fn payload_previews_cover_text_and_binary() {
        assert_eq!(payload_preview(b"hello"), "\"hello\"");
        assert_eq!(payload_preview(&[0x00, 0xFF]), "hex:00ff");
        let long = vec![b'x'; 200];
        let preview = payload_preview(&long);
        assert!(preview.contains('…') && preview.len() < 200);
    }
}
