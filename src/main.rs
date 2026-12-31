mod aof;
mod db;
mod engine;
mod rdb;
mod resp;
mod stats;

use bytes::BytesMut;
use db::{DbConfig, EvictionPolicy};
use engine::StorageEngine;
use resp::{MAX_FRAME_BYTES, Value, try_parse_command_with_limit};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, interval};

fn db_config_from_env() -> DbConfig {
    let max_memory_bytes = std::env::var("OXIDE_MAX_MEMORY")
        .ok()
        .and_then(|v| v.parse::<usize>().ok());
    let max_keys = std::env::var("OXIDE_MAX_KEYS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok());
    let eviction_policy = match std::env::var("OXIDE_EVICTION_POLICY")
        .unwrap_or_default()
        .to_ascii_lowercase()
        .as_str()
    {
        "allkeys-lru" => EvictionPolicy::AllKeysLru,
        "volatile-lru" => EvictionPolicy::VolatileLru,
        _ => EvictionPolicy::VolatileTtl,
    };

    DbConfig {
        max_memory_bytes,
        max_keys,
        eviction_policy,
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let rdb_path = std::env::var("OXIDE_RDB_PATH").unwrap_or_else(|_| "dump.rdb".to_string());
    let aof_path = std::env::var("OXIDE_AOF_PATH").unwrap_or_else(|_| "appendonly.aof".to_string());
    let addr = std::env::var("OXIDE_ADDR").unwrap_or_else(|_| "127.0.0.1:6379".to_string());
    let config = db_config_from_env();

    // Fail-closed startup recovery: refuse to serve clients if persisted state is
    // corrupted, truncated, unreadable, sequence-gapped, or exceeds configured capacity.
    let (engine, report) = match StorageEngine::open(&rdb_path, &aof_path, config).await {
        Ok(ok) => ok,
        Err(e) => {
            eprintln!("[recovery] FATAL: {}", e);
            return Err(e.into());
        }
    };

    println!(
        "[recovery] Ready: rdb_entries={} (seq={:?}), aof_replayed={}, aof_skipped={}, final_seq={}",
        report.rdb_entries_loaded,
        report.rdb_snapshot_seq,
        report.aof_records_replayed,
        report.aof_records_skipped,
        report.final_seq
    );

    let reaper_engine = engine.clone();
    tokio::spawn(async move {
        let mut ticker = interval(Duration::from_millis(500));
        loop {
            ticker.tick().await;
            let purged = reaper_engine.purge_expired().await;
            if purged > 0 {
                println!("[reaper] Purged {} expired key(s) from memory", purged);
            }
        }
    });

    let listener = TcpListener::bind(&addr).await?;
    println!("oxide-kv server listening on {}", addr);

    loop {
        let (socket, client_addr) = listener.accept().await?;
        println!("Client connected: {}", client_addr);

        let engine_clone = engine.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, engine_clone).await {
                eprintln!("Connection error: {:?}", e);
            }
        });
    }
}

async fn handle_client(
    socket: TcpStream,
    engine: StorageEngine,
) -> Result<(), Box<dyn std::error::Error>> {
    handle_client_with_limit(socket, engine, MAX_FRAME_BYTES).await
}

/// Send a protocol error frame and half-close cleanly (draining a small bounded
/// amount of already-queued kernel RX bytes so Linux does not emit a TCP RST
/// before the client reads the `-ERR` frame).
async fn send_error_and_close(socket: &mut TcpStream, err: String) {
    let err_frame = Value::Error(err).serialize();
    let _ = socket.write_all(&err_frame).await;
    let _ = socket.flush().await;
    let mut discard = [0u8; 4096];
    for _ in 0..4 {
        match socket.try_read(&mut discard) {
            Ok(0) | Err(_) => break,
            Ok(_) => continue,
        }
    }
    let _ = socket.shutdown().await;
}

async fn handle_client_with_limit(
    mut socket: TcpStream,
    engine: StorageEngine,
    max_frame_bytes: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut buffer = BytesMut::with_capacity(4096.min(max_frame_bytes));
    let mut chunk = [0u8; 8192];

    loop {
        loop {
            match try_parse_command_with_limit(&buffer, max_frame_bytes) {
                Ok(Some((args, consumed))) => {
                    let _ = buffer.split_to(consumed);
                    if args.is_empty() {
                        continue;
                    }
                    let response = execute_command(&args, &engine).await;
                    socket.write_all(&response.serialize()).await?;
                }
                Ok(None) => break,
                Err(err) => {
                    send_error_and_close(&mut socket, err).await;
                    return Ok(());
                }
            }
        }

        // Restrict receive operations to the remaining permitted aggregate buffer budget.
        let remaining = max_frame_bytes.saturating_sub(buffer.len());
        if remaining == 0 {
            send_error_and_close(
                &mut socket,
                format!(
                    "Protocol error: request exceeds maximum frame size ({} bytes)",
                    max_frame_bytes
                ),
            )
            .await;
            return Ok(());
        }

        let to_read = remaining.min(chunk.len());
        let bytes_read = socket.read(&mut chunk[..to_read]).await?;
        if bytes_read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..bytes_read]);
    }
    Ok(())
}

async fn execute_command(args: &[String], engine: &StorageEngine) -> Value {
    let cmd = args[0].to_uppercase();
    let db = engine.db();
    match cmd.as_str() {
        "ECHO" => {
            if args.len() != 2 {
                Value::Error("wrong number of arguments for 'echo' command".to_string())
            } else {
                Value::BulkString(args[1].clone())
            }
        }
        "PING" => {
            if args.len() > 1 {
                Value::BulkString(args[1].clone())
            } else {
                Value::SimpleString("PONG".to_string())
            }
        }
        "SET" => {
            if args.len() == 3 {
                match engine.set(args[1].clone(), args[2].clone(), None).await {
                    Ok(()) => Value::SimpleString("OK".to_string()),
                    Err(err) => Value::Error(err.to_string()),
                }
            } else if args.len() == 5 && args[3].eq_ignore_ascii_case("EX") {
                match args[4].parse::<u64>() {
                    Ok(sec) => match engine
                        .set(args[1].clone(), args[2].clone(), Some(sec))
                        .await
                    {
                        Ok(()) => Value::SimpleString("OK".to_string()),
                        Err(err) => Value::Error(err.to_string()),
                    },
                    Err(_) => Value::Error("value is not an integer or out of range".to_string()),
                }
            } else {
                Value::Error("wrong number of arguments for 'set' command".to_string())
            }
        }
        "GET" => {
            if args.len() != 2 {
                Value::Error("wrong number of arguments for 'get' command".to_string())
            } else {
                match db.get(&args[1]).await {
                    Some(val) => Value::BulkString(val),
                    None => Value::Null,
                }
            }
        }
        "STRLEN" => {
            if args.len() != 2 {
                Value::Error("wrong number of arguments for 'strlen' command".to_string())
            } else {
                Value::Integer(db.strlen(&args[1]).await)
            }
        }
        "APPEND" => {
            if args.len() != 3 {
                Value::Error("wrong number of arguments for 'append' command".to_string())
            } else {
                match engine.append(args[1].clone(), args[2].clone()).await {
                    Ok(len) => Value::Integer(len),
                    Err(err) => Value::Error(err.to_string()),
                }
            }
        }
        "DEL" => {
            if args.len() < 2 {
                Value::Error("wrong number of arguments for 'del' command".to_string())
            } else {
                match engine.del(&args[1..]).await {
                    Ok(deleted) => Value::Integer(deleted),
                    Err(err) => Value::Error(err.to_string()),
                }
            }
        }
        "EXISTS" => {
            if args.len() < 2 {
                Value::Error("wrong number of arguments for 'exists' command".to_string())
            } else {
                Value::Integer(db.exists(&args[1..]).await)
            }
        }
        "INCR" => {
            if args.len() != 2 {
                Value::Error("wrong number of arguments for 'incr' command".to_string())
            } else {
                match engine.incrby(args[1].clone(), 1).await {
                    Ok(val) => Value::Integer(val),
                    Err(err) => Value::Error(err.to_string()),
                }
            }
        }
        "INCRBY" => {
            if args.len() != 3 {
                Value::Error("wrong number of arguments for 'incrby' command".to_string())
            } else {
                match args[2].parse::<i64>() {
                    Ok(delta) => match engine.incrby(args[1].clone(), delta).await {
                        Ok(val) => Value::Integer(val),
                        Err(err) => Value::Error(err.to_string()),
                    },
                    Err(_) => Value::Error("value is not an integer or out of range".to_string()),
                }
            }
        }
        "DECR" => {
            if args.len() != 2 {
                Value::Error("wrong number of arguments for 'decr' command".to_string())
            } else {
                match engine.decrby(args[1].clone(), 1).await {
                    Ok(val) => Value::Integer(val),
                    Err(err) => Value::Error(err.to_string()),
                }
            }
        }
        "DECRBY" => {
            if args.len() != 3 {
                Value::Error("wrong number of arguments for 'decrby' command".to_string())
            } else {
                match args[2].parse::<i64>() {
                    Ok(delta) => match engine.decrby(args[1].clone(), delta).await {
                        Ok(val) => Value::Integer(val),
                        Err(err) => Value::Error(err.to_string()),
                    },
                    Err(_) => Value::Error("value is not an integer or out of range".to_string()),
                }
            }
        }
        "EXPIRE" => {
            if args.len() != 3 {
                Value::Error("wrong number of arguments for 'expire' command".to_string())
            } else {
                match args[2].parse::<u64>() {
                    Ok(sec) => match engine.expire(&args[1], sec).await {
                        Ok(res) => Value::Integer(res),
                        Err(err) => Value::Error(err.to_string()),
                    },
                    Err(_) => Value::Error("value is not an integer or out of range".to_string()),
                }
            }
        }
        "PERSIST" => {
            if args.len() != 2 {
                Value::Error("wrong number of arguments for 'persist' command".to_string())
            } else {
                match engine.persist(&args[1]).await {
                    Ok(res) => Value::Integer(res),
                    Err(err) => Value::Error(err.to_string()),
                }
            }
        }
        "TTL" => {
            if args.len() != 2 {
                Value::Error("wrong number of arguments for 'ttl' command".to_string())
            } else {
                Value::Integer(db.ttl(&args[1]).await)
            }
        }
        "KEYS" => {
            if args.len() != 2 {
                Value::Error("wrong number of arguments for 'keys' command".to_string())
            } else {
                let matched = db.keys(&args[1]).await;
                Value::Array(matched.into_iter().map(Value::BulkString).collect())
            }
        }
        "DBSIZE" => Value::Integer(db.dbsize().await),
        "BGSAVE" => {
            if args.len() != 1 {
                Value::Error("wrong number of arguments for 'bgsave' command".to_string())
            } else {
                match engine.bgsave().await {
                    Ok(handle) => {
                        tokio::spawn(async move {
                            match handle.await {
                                Ok(Ok(count)) => {
                                    println!("[rdb] Background save completed ({} key(s))", count);
                                }
                                Ok(Err(e)) => {
                                    eprintln!("[rdb] Background save I/O error: {:?}", e);
                                }
                                Err(e) => {
                                    eprintln!("[rdb] Background save task failed: {:?}", e);
                                }
                            }
                        });
                        Value::SimpleString("Background saving started".to_string())
                    }
                    Err(err) => Value::Error(err.to_string()),
                }
            }
        }
        "FLUSHDB" => match engine.flushdb().await {
            Ok(()) => Value::SimpleString("OK".to_string()),
            Err(err) => Value::Error(err.to_string()),
        },
        "MSET" => {
            if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
                Value::Error("wrong number of arguments for 'mset' command".to_string())
            } else {
                let pairs: Vec<(String, String)> = args[1..]
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|c| (c[0].clone(), c[1].clone()))
                    .collect();
                match engine.mset(&pairs).await {
                    Ok(()) => Value::SimpleString("OK".to_string()),
                    Err(err) => Value::Error(err.to_string()),
                }
            }
        }
        "MGET" => {
            if args.len() < 2 {
                Value::Error("wrong number of arguments for 'mget' command".to_string())
            } else {
                let values = db.mget(&args[1..]).await;
                let resp_items = values
                    .into_iter()
                    .map(|v| match v {
                        Some(val) => Value::BulkString(val),
                        None => Value::Null,
                    })
                    .collect();
                Value::Array(resp_items)
            }
        }
        _ => Value::Error(format!("unknown command '{}'", cmd)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use resp::MAX_BULK_LEN;
    use std::path::PathBuf;

    fn unique_test_paths(label: &str) -> (PathBuf, PathBuf) {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("oxide_kv_main_{}_{}", label, nanos));
        std::fs::create_dir_all(&dir).unwrap();
        (dir.join("dump.rdb"), dir.join("appendonly.aof"))
    }

    fn cleanup_test_paths(rdb: &PathBuf, aof: &PathBuf) {
        let _ = std::fs::remove_file(rdb);
        let _ = std::fs::remove_file(aof);
        if let Some(p) = rdb.parent() {
            let _ = std::fs::remove_dir(p);
        }
    }

    #[tokio::test]
    async fn bgsave_command_returns_redis_standard_response() {
        let (rdb_path, aof_path) = unique_test_paths("bgsave_cmd");

        let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();
        engine
            .set("hello".into(), "world".into(), None)
            .await
            .unwrap();

        let resp = execute_command(&["BGSAVE".to_string()], &engine).await;
        assert_eq!(resp.serialize(), b"+Background saving started\r\n");

        for _ in 0..50 {
            if !engine.rdb().is_saving() && rdb_path.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(rdb_path.exists());

        cleanup_test_paths(&rdb_path, &aof_path);
    }

    #[tokio::test]
    async fn handle_client_handles_partial_reads_and_oversized_bulk_bailout() {
        let (rdb_path, aof_path) = unique_test_paths("tcp_partial");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();

        let server_task = tokio::spawn({
            let engine = engine.clone();
            async move {
                let (sock, _) = listener.accept().await.unwrap();
                handle_client(sock, engine.clone()).await.unwrap();
                let (sock2, _) = listener.accept().await.unwrap();
                handle_client(sock2, engine).await.unwrap();
            }
        });

        // Connection 1: fragmented RESP command across multiple TCP chunks.
        {
            let mut client = TcpStream::connect(addr).await.unwrap();
            for chunk in [b"*1\r" as &[u8], b"\n$4\r", b"\nPI", b"NG\r\n"] {
                client.write_all(chunk).await.unwrap();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let mut resp = [0u8; 16];
            let n = client.read(&mut resp).await.unwrap();
            assert_eq!(&resp[..n], b"+PONG\r\n");
        }

        // Connection 2: oversized bulk length header -> early error & clean close.
        {
            let mut client = TcpStream::connect(addr).await.unwrap();
            let bad = format!("*1\r\n${}\r\n", MAX_BULK_LEN + 100);
            client.write_all(bad.as_bytes()).await.unwrap();

            let mut resp = Vec::new();
            client.read_to_end(&mut resp).await.unwrap();
            let resp_str = String::from_utf8_lossy(&resp);
            assert!(resp_str.starts_with("-ERR Protocol error: invalid bulk length"));
        }

        server_task.await.unwrap();
        cleanup_test_paths(&rdb_path, &aof_path);
    }

    #[tokio::test]
    async fn r_02_tcp_aggregate_frame_budget_blocks_oversized_and_allows_pipelined() {
        let (rdb_path, aof_path) = unique_test_paths("tcp_budget");
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();

        // Use a tight 48-byte aggregate frame budget to test exact TCP boundaries.
        const BUDGET: usize = 48;

        let server_task = tokio::spawn({
            let engine = engine.clone();
            async move {
                // Connection 1: pipelined + fragmented valid frames under budget.
                let (sock1, _) = listener.accept().await.unwrap();
                handle_client_with_limit(sock1, engine.clone(), BUDGET)
                    .await
                    .unwrap();
                // Connection 2: complete multi-bulk request exceeding budget -> rejected before execution.
                let (sock2, _) = listener.accept().await.unwrap();
                handle_client_with_limit(sock2, engine, BUDGET)
                    .await
                    .unwrap();
            }
        });

        // Connection 1: two pipelined SET commands totaling > 48 bytes together, each <= 48 bytes.
        {
            let mut client = TcpStream::connect(addr).await.unwrap();
            let cmd1 = b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n"; // 29 bytes <= 48
            let cmd2 = b"*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1\r\n2\r\n"; // 29 bytes <= 48
            assert!(cmd1.len() <= BUDGET);
            assert!(cmd1.len() + cmd2.len() > BUDGET);

            let mut both = Vec::new();
            both.extend_from_slice(cmd1);
            both.extend_from_slice(cmd2);
            client.write_all(&both).await.unwrap();

            let mut out = [0u8; 10];
            client.read_exact(&mut out).await.unwrap();
            assert_eq!(&out, b"+OK\r\n+OK\r\n");
        }

        // Connection 2: single complete SET command exceeding 48-byte budget must NEVER execute.
        {
            let mut client = TcpStream::connect(addr).await.unwrap();
            let oversized_cmd =
                b"*3\r\n$3\r\nSET\r\n$3\r\nbad\r\n$30\r\n012345678901234567890123456789\r\n";
            assert!(oversized_cmd.len() > BUDGET);
            client.write_all(oversized_cmd).await.unwrap();

            let mut resp = Vec::new();
            client.read_to_end(&mut resp).await.unwrap();
            let resp_str = String::from_utf8_lossy(&resp);
            assert!(resp_str.contains("maximum frame size"));
        }

        server_task.await.unwrap();
        // Verify oversized command was NOT executed!
        assert_eq!(engine.db().get("a").await.as_deref(), Some("1"));
        assert_eq!(engine.db().get("b").await.as_deref(), Some("2"));
        assert_eq!(engine.db().get("bad").await, None);

        cleanup_test_paths(&rdb_path, &aof_path);
    }
}
