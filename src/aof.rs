use std::io::{self, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;

use crate::db::Db;
use crate::rdb::crc32;

const AOF_PREFIX_V2: &str = "OXAOF2 ";

/// Parsed, checksum-verified AOF v2 mutation record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AofRecord {
    pub seq: u64,
    pub evicted_keys: Vec<String>,
    pub cmd_args: Vec<String>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AofFaultMode {
    None,
    FailBeforeWrite,
    FailAfterPartialWrite,
    FailOnSync,
    FailAfterPartialWriteAndRollbackFail,
}

struct AofInner {
    file: File,
    valid_len: u64,
    next_standalone_seq: u64,
    faulted: Option<String>,
    #[cfg(test)]
    next_fault: AofFaultMode,
    #[cfg(test)]
    next_sync_barrier: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
}

#[derive(Clone)]
pub struct Aof {
    path: Arc<PathBuf>,
    inner: Arc<Mutex<AofInner>>,
}

fn format_aof_arg(arg: &str) -> String {
    let needs_quotes = arg.is_empty()
        || arg
            .chars()
            .any(|c| c.is_whitespace() || c == '"' || c == '\'' || c == '\\');
    if !needs_quotes {
        return arg.to_string();
    }

    let mut out = String::with_capacity(arg.len() + 2);
    out.push('"');
    for ch in arg.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

/// Strict AOF argument tokenizer that rejects unclosed quotes and dangling escapes.
fn parse_aof_tokens(line: &str) -> Result<Vec<String>, String> {
    let mut args = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut quote_char = '"';
    let mut escaped = false;
    let mut token_started = false;

    for ch in line.chars() {
        if escaped {
            let unescaped = match ch {
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                '\\' => '\\',
                '"' => '"',
                '\'' => '\'',
                other => other,
            };
            current.push(unescaped);
            escaped = false;
            token_started = true;
            continue;
        }

        if in_quotes {
            if ch == '\\' {
                escaped = true;
            } else if ch == quote_char {
                in_quotes = false;
            } else {
                current.push(ch);
            }
        } else if ch == '"' || ch == '\'' {
            in_quotes = true;
            quote_char = ch;
            token_started = true;
        } else if ch.is_whitespace() {
            if token_started {
                args.push(std::mem::take(&mut current));
                token_started = false;
            }
        } else {
            current.push(ch);
            token_started = true;
        }
    }

    if escaped {
        return Err("dangling escape sequence in AOF record".to_string());
    }
    if in_quotes {
        return Err("unclosed quoted string in AOF record".to_string());
    }
    if token_started {
        args.push(current);
    }

    Ok(args)
}

fn validate_aof_command(args: &[String]) -> Result<(), String> {
    if args.is_empty() {
        return Err("empty command in AOF record".to_string());
    }
    let cmd = args[0].to_uppercase();
    match cmd.as_str() {
        "SET" if args.len() == 3 => Ok(()),
        "SET" if args.len() == 5 && args[3].eq_ignore_ascii_case("PXAT") => {
            args[4]
                .parse::<u64>()
                .map_err(|_| "invalid PXAT timestamp in SET record".to_string())?;
            Ok(())
        }
        "MSET" if args.len() >= 3 && (args.len() - 1).is_multiple_of(2) => Ok(()),
        "DEL" if args.len() >= 2 => Ok(()),
        "INCR" | "DECR" | "PERSIST" if args.len() == 2 => Ok(()),
        "INCRBY" | "DECRBY" if args.len() == 3 => {
            args[2]
                .parse::<i64>()
                .map_err(|_| format!("invalid integer delta in {} record", cmd))?;
            Ok(())
        }
        "APPEND" if args.len() == 3 => Ok(()),
        "PEXPIREAT" if args.len() == 3 => {
            args[2]
                .parse::<u64>()
                .map_err(|_| "invalid PEXPIREAT timestamp in AOF record".to_string())?;
            Ok(())
        }
        "FLUSHDB" if args.len() == 1 => Ok(()),
        _ => Err(format!("unsupported or malformed AOF command '{}'", cmd)),
    }
}

/// Encode an authoritative AOF v2 framed record:
/// `OXAOF2 <crc32_hex> <seq> <evict_count> [<evicted_keys>...] <cmd> [<args>...]\n`
pub fn encode_record(seq: u64, evicted_keys: &[String], cmd_args: &[String]) -> String {
    let mut parts = Vec::with_capacity(2 + evicted_keys.len() + cmd_args.len());
    parts.push(seq.to_string());
    parts.push(evicted_keys.len().to_string());
    for k in evicted_keys {
        parts.push(format_aof_arg(k));
    }
    for arg in cmd_args {
        parts.push(format_aof_arg(arg));
    }
    let body = parts.join(" ");
    let checksum = crc32(body.as_bytes());
    format!("{}{:08x} {}\n", AOF_PREFIX_V2, checksum, body)
}

/// Decode and validate a single raw AOF v2 line (must end with `\n`).
pub fn decode_record_line(raw_line: &[u8], line_no: usize) -> Result<AofRecord, io::Error> {
    if !raw_line.ends_with(b"\n") {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!(
                "AOF line {} is truncated (missing trailing newline)",
                line_no
            ),
        ));
    }

    let line_str = std::str::from_utf8(raw_line).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("AOF line {} contains invalid UTF-8", line_no),
        )
    })?;
    let trimmed = line_str.trim_end_matches(['\r', '\n']);

    let Some(rest) = trimmed.strip_prefix(AOF_PREFIX_V2) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "AOF line {} missing OXAOF2 frame header (corrupted or unsupported legacy unframed AOF)",
                line_no
            ),
        ));
    };

    let Some((crc_hex, body)) = rest.split_once(' ') else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("AOF line {} malformed checksum separator", line_no),
        ));
    };

    if crc_hex.len() != 8 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("AOF line {} invalid checksum width", line_no),
        ));
    }

    let expected_crc = u32::from_str_radix(crc_hex, 16).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("AOF line {} invalid checksum hex", line_no),
        )
    })?;
    let actual_crc = crc32(body.as_bytes());
    if actual_crc != expected_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "AOF line {} CRC-32 mismatch (expected {:08x}, got {:08x})",
                line_no, expected_crc, actual_crc
            ),
        ));
    }

    let tokens = parse_aof_tokens(body).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("AOF line {} parse error: {}", line_no, e),
        )
    })?;

    if tokens.len() < 3 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("AOF line {} missing required fields", line_no),
        ));
    }

    let seq: u64 = tokens[0].parse().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("AOF line {} invalid sequence number", line_no),
        )
    })?;
    if seq == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("AOF line {} sequence number must be >= 1", line_no),
        ));
    }

    let evict_count: usize = tokens[1].parse().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("AOF line {} invalid eviction count", line_no),
        )
    })?;

    let cmd_start = 2usize.checked_add(evict_count).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("AOF line {} eviction count overflow", line_no),
        )
    })?;

    if tokens.len() <= cmd_start {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("AOF line {} truncated before command payload", line_no),
        ));
    }

    let evicted_keys = tokens[2..cmd_start].to_vec();
    let cmd_args = tokens[cmd_start..].to_vec();
    validate_aof_command(&cmd_args).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("AOF line {}: {}", line_no, e),
        )
    })?;

    Ok(AofRecord {
        seq,
        evicted_keys,
        cmd_args,
    })
}

impl Aof {
    /// Open or create the AOF file for durable append-and-sync writes.
    /// Does not truncate or overwrite existing records.
    pub async fn new<P: AsRef<Path>>(path: P) -> Result<Self, io::Error> {
        let path_buf = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path_buf)
            .await?;

        let valid_len = file.metadata().await?.len();
        file.seek(SeekFrom::Start(valid_len)).await?;

        Ok(Aof {
            path: Arc::new(path_buf),
            inner: Arc::new(Mutex::new(AofInner {
                file,
                valid_len,
                next_standalone_seq: 1,
                faulted: None,
                #[cfg(test)]
                next_fault: AofFaultMode::None,
                #[cfg(test)]
                next_sync_barrier: None,
            })),
        })
    }

    #[allow(dead_code)]
    pub fn path(&self) -> &Path {
        self.path.as_path()
    }

    #[allow(dead_code)]
    pub async fn is_faulted(&self) -> bool {
        self.inner.lock().await.faulted.is_some()
    }

    #[cfg(test)]
    pub async fn set_next_fault(&self, mode: AofFaultMode) {
        self.inner.lock().await.next_fault = mode;
    }

    /// Install a one-shot deterministic synchronization barrier paused inside the
    /// next `append_record` right before `sync_data()` completes.
    /// Returns `(entered_sync, allow_finish)`.
    #[cfg(test)]
    pub async fn arm_next_sync_barrier(
        &self,
    ) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        let entered = Arc::new(tokio::sync::Notify::new());
        let allow = Arc::new(tokio::sync::Notify::new());
        self.inner.lock().await.next_sync_barrier =
            Some((Arc::clone(&entered), Arc::clone(&allow)));
        (entered, allow)
    }

    /// Durably append one framed AOF v2 record (`write_all` + `flush` + `sync_data`).
    ///
    /// On any I/O failure, attempts to truncate the file back to its pre-write offset
    /// (`set_len` + `sync_data`). If rollback succeeds, the error is returned and the AOF
    /// remains usable. If rollback fails, the on-disk state is uncertain and the AOF enters
    /// a fail-closed `faulted` state rejecting all subsequent writes.
    pub async fn append_record(
        &self,
        seq: u64,
        evicted_keys: &[String],
        cmd_args: &[String],
    ) -> Result<(), io::Error> {
        let mut inner = self.inner.lock().await;
        if let Some(ref reason) = inner.faulted {
            return Err(io::Error::other(format!(
                "AOF persistence is faulted (fail-closed): {}",
                reason
            )));
        }

        let line = encode_record(seq, evicted_keys, cmd_args);
        let bytes = line.as_bytes();
        let prev_len = inner.valid_len;

        #[cfg(test)]
        let fault = std::mem::replace(&mut inner.next_fault, AofFaultMode::None);
        #[cfg(test)]
        let sync_barrier = inner.next_sync_barrier.take();

        #[cfg(test)]
        if fault == AofFaultMode::FailBeforeWrite {
            return Err(io::Error::other("injected AOF failure before write"));
        }

        let write_and_sync_res: Result<(), io::Error> = async {
            inner.file.seek(SeekFrom::Start(prev_len)).await?;

            #[cfg(test)]
            if matches!(
                fault,
                AofFaultMode::FailAfterPartialWrite
                    | AofFaultMode::FailAfterPartialWriteAndRollbackFail
            ) {
                let partial = &bytes[..bytes.len().min(10)];
                inner.file.write_all(partial).await?;
                inner.file.flush().await?;
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "injected AOF partial write failure",
                ));
            }

            inner.file.write_all(bytes).await?;
            inner.file.flush().await?;

            #[cfg(test)]
            if fault == AofFaultMode::FailOnSync {
                return Err(io::Error::other("injected AOF sync_data failure"));
            }

            #[cfg(test)]
            if let Some((entered, allow)) = sync_barrier {
                entered.notify_one();
                allow.notified().await;
            }

            inner.file.sync_data().await?;
            Ok(())
        }
        .await;

        match write_and_sync_res {
            Ok(()) => {
                inner.valid_len = prev_len + bytes.len() as u64;
                if seq >= inner.next_standalone_seq {
                    inner.next_standalone_seq = seq + 1;
                }
                Ok(())
            }
            Err(orig_err) => {
                // Attempt deterministic rollback to `prev_len` so partial/unsynced bytes
                // do not corrupt subsequent records or recovery.
                let rollback_res: Result<(), io::Error> = async {
                    #[cfg(test)]
                    if fault == AofFaultMode::FailAfterPartialWriteAndRollbackFail {
                        return Err(io::Error::other("injected AOF rollback truncate failure"));
                    }
                    inner.file.set_len(prev_len).await?;
                    inner.file.seek(SeekFrom::Start(prev_len)).await?;
                    inner.file.sync_data().await?;
                    Ok(())
                }
                .await;

                if let Err(rb_err) = rollback_res {
                    let msg = format!(
                        "write/sync error ({}) followed by rollback failure ({}); disk state uncertain",
                        orig_err, rb_err
                    );
                    inner.faulted = Some(msg.clone());
                    return Err(io::Error::other(msg));
                }

                Err(orig_err)
            }
        }
    }

    /// Convenience helper for standalone AOF tests that append commands sequentially.
    #[allow(dead_code)]
    pub async fn append_command(&self, args: &[String]) -> Result<(), io::Error> {
        let seq = self.inner.lock().await.next_standalone_seq;
        self.append_record(seq, &[], args).await
    }

    /// Read and strictly validate all records from an AOF v2 file.
    ///
    /// Returns `Ok(None)` ONLY when the file does not exist (`ErrorKind::NotFound`).
    /// Any I/O error, truncation, checksum mismatch, malformed record, or non-contiguous
    /// sequence number fails closed with `Err`.
    pub async fn read_records<P: AsRef<Path>>(
        path: P,
    ) -> Result<Option<Vec<AofRecord>>, io::Error> {
        let file = match File::open(path.as_ref()).await {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };

        let mut reader = BufReader::new(file);
        let mut raw_line = Vec::new();
        let mut records: Vec<AofRecord> = Vec::new();
        let mut line_no = 0usize;

        loop {
            raw_line.clear();
            let n = reader.read_until(b'\n', &mut raw_line).await?;
            if n == 0 {
                break;
            }
            line_no += 1;

            let record = decode_record_line(&raw_line, line_no)?;
            if let Some(prev) = records.last() {
                let expected = prev.seq + 1;
                if record.seq != expected {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "AOF line {} sequence discontinuity: expected seq={}, got seq={}",
                            line_no, expected, record.seq
                        ),
                    ));
                }
            }
            records.push(record);
        }

        Ok(Some(records))
    }

    /// Standalone loader used by AOF unit tests; replays all validated records into `db`.
    #[allow(dead_code)]
    pub async fn load<P: AsRef<Path>>(path: P, db: &Db) -> Result<usize, io::Error> {
        let Some(records) = Self::read_records(path).await? else {
            return Ok(0);
        };
        if let Some(first) = records.first()
            && first.seq != 1
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "AOF starts at seq={}, expected seq=1 when loading without RDB snapshot",
                    first.seq
                ),
            ));
        }

        let count = records.len();
        for rec in records {
            db.apply_recovered_record(rec.seq, &rec.evicted_keys, &rec.cmd_args)
                .await
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::current_unix_ms;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn unique_aof_path(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "oxide_kv_{}_{}.aof",
            label,
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[tokio::test]
    async fn replays_mset_persist_and_quoted_values() {
        let path = unique_aof_path("mset_quoted");

        {
            let aof = Aof::new(&path).await.unwrap();
            aof.append_command(&["SET".into(), "greeting".into(), "hello world".into()])
                .await
                .unwrap();
            aof.append_command(&[
                "MSET".into(),
                "a".into(),
                "1".into(),
                "b".into(),
                "two words".into(),
            ])
            .await
            .unwrap();
            let future_ms = current_unix_ms() + 120_000;
            aof.append_command(&["PEXPIREAT".into(), "a".into(), future_ms.to_string()])
                .await
                .unwrap();
            aof.append_command(&["PERSIST".into(), "a".into()])
                .await
                .unwrap();
        }

        let db = Db::new();
        let replayed = Aof::load(&path, &db).await.unwrap();
        assert_eq!(replayed, 4);
        assert_eq!(db.get("greeting").await.as_deref(), Some("hello world"));
        assert_eq!(db.get("a").await.as_deref(), Some("1"));
        assert_eq!(db.get("b").await.as_deref(), Some("two words"));
        assert_eq!(db.ttl("a").await, -1);

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn replays_incrby_decrby_and_append() {
        let path = unique_aof_path("incr_decr_append");

        {
            let aof = Aof::new(&path).await.unwrap();
            for cmd in [
                vec!["INCRBY", "c", "10"],
                vec!["INCRBY", "c", "5"],
                vec!["DECRBY", "c", "3"],
                vec!["DECRBY", "d", "7"],
                vec!["APPEND", "s", "hello"],
                vec!["APPEND", "s", " world"],
            ] {
                let args: Vec<String> = cmd.into_iter().map(String::from).collect();
                aof.append_command(&args).await.unwrap();
            }
        }

        let db = Db::new();
        let replayed = Aof::load(&path, &db).await.unwrap();
        assert_eq!(replayed, 6);
        assert_eq!(db.get("c").await.as_deref(), Some("12"));
        assert_eq!(db.get("d").await.as_deref(), Some("-7"));
        assert_eq!(db.get("s").await.as_deref(), Some("hello world"));

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn p_03_rolls_back_partial_write_and_faults_on_rollback_failure() {
        let path = unique_aof_path("rollback");
        let aof = Aof::new(&path).await.unwrap();

        aof.append_record(1, &[], &["SET".into(), "k1".into(), "v1".into()])
            .await
            .unwrap();

        // Inject partial write failure; rollback should truncate back cleanly.
        aof.set_next_fault(AofFaultMode::FailAfterPartialWrite)
            .await;
        assert!(
            aof.append_record(2, &[], &["SET".into(), "k2".into(), "v2".into()])
                .await
                .is_err()
        );
        assert!(!aof.is_faulted().await);

        // Subsequent write with seq=2 succeeds cleanly and AOF remains valid.
        aof.append_record(2, &[], &["SET".into(), "k2".into(), "ok".into()])
            .await
            .unwrap();

        let records = Aof::read_records(&path).await.unwrap().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].cmd_args, vec!["SET", "k2", "ok"]);

        // Inject partial write + rollback failure -> enters fail-closed faulted state.
        aof.set_next_fault(AofFaultMode::FailAfterPartialWriteAndRollbackFail)
            .await;
        assert!(
            aof.append_record(3, &[], &["SET".into(), "k3".into(), "v3".into()])
                .await
                .is_err()
        );
        assert!(aof.is_faulted().await);
        // Further writes are rejected fail-closed.
        assert!(
            aof.append_record(3, &[], &["SET".into(), "k4".into(), "v4".into()])
                .await
                .is_err()
        );

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn p_06_rejects_malformed_truncated_and_corrupted_aof() {
        let path = unique_aof_path("corrupt");

        // 1. Truncated line without trailing newline.
        std::fs::write(&path, b"OXAOF2 00000000 1 0 SET a 1").unwrap();
        assert!(Aof::read_records(&path).await.is_err());

        // 2. Checksum mismatch.
        let valid_line = encode_record(1, &[], &["SET".into(), "a".into(), "1".into()]);
        let tampered = valid_line.replace("SET a 1", "SET a 2");
        std::fs::write(&path, tampered).unwrap();
        assert!(Aof::read_records(&path).await.is_err());

        // 3. Legacy unframed AOF rejected fail-closed.
        std::fs::write(&path, b"SET a 1\n").unwrap();
        assert!(Aof::read_records(&path).await.is_err());

        // 4. Sequence gap rejected fail-closed.
        let r1 = encode_record(1, &[], &["SET".into(), "a".into(), "1".into()]);
        let r3 = encode_record(3, &[], &["SET".into(), "b".into(), "2".into()]);
        std::fs::write(&path, format!("{}{}", r1, r3)).unwrap();
        assert!(Aof::read_records(&path).await.is_err());

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn reg_03_aof_absolute_pxat_does_not_resurrect_expired_keys() {
        let path = unique_aof_path("abs_expiry");
        {
            let aof = Aof::new(&path).await.unwrap();
            // Already-elapsed deadline in the past.
            let past_ms = current_unix_ms().saturating_sub(5_000);
            aof.append_record(
                1,
                &[],
                &[
                    "SET".into(),
                    "gone".into(),
                    "stale".into(),
                    "PXAT".into(),
                    past_ms.to_string(),
                ],
            )
            .await
            .unwrap();
            // Future deadline.
            let future_ms = current_unix_ms() + 60_000;
            aof.append_record(
                2,
                &[],
                &[
                    "SET".into(),
                    "alive".into(),
                    "fresh".into(),
                    "PXAT".into(),
                    future_ms.to_string(),
                ],
            )
            .await
            .unwrap();
        }

        let db = Db::new();
        Aof::load(&path, &db).await.unwrap();
        assert_eq!(db.get("gone").await, None);
        assert_eq!(db.get("alive").await.as_deref(), Some("fresh"));
        assert!(db.ttl("alive").await > 0);

        let _ = std::fs::remove_file(&path);
    }
}
