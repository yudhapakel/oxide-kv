mod aof;
mod db;
mod rdb;
mod resp;
mod stats;

use aof::Aof;
use bytes::BytesMut;
use db::{Db, DbConfig, EvictionPolicy};
use rdb::RdbSaver;
use resp::{MAX_BULK_LEN, Value, try_parse_command};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, interval};

const MAX_CLIENT_BUFFER: usize = MAX_BULK_LEN + 1024 * 1024;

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
    let rdb_path = "dump.rdb";
    let aof_path = "appendonly.aof";
    let db = Db::with_config(db_config_from_env());

    match RdbSaver::load(rdb_path, &db).await {
        Ok(count) if count > 0 => {
            println!("[rdb] Loaded {} key(s) from {}", count, rdb_path);
        }
        Ok(_) => {}
        Err(e) => {
            eprintln!("[rdb] Error loading {}: {:?}", rdb_path, e);
        }
    }

    match Aof::load(aof_path, &db).await {
        Ok(count) if count > 0 => {
            println!("[aof] Replayed {} mutation(s) from {}", count, aof_path);
        }
        Ok(_) => {
            println!("[aof] No previous state found or file empty");
        }
        Err(e) => {
            eprintln!("[aof] Error loading {}: {:?}", aof_path, e);
        }
    }

    let aof = Aof::new(aof_path).await?;
    let rdb = RdbSaver::new(rdb_path);

    let reaper_db = db.clone();
    tokio::spawn(async move {
        let mut ticker = interval(Duration::from_millis(500));
        loop {
            ticker.tick().await;
            let purged = reaper_db.purge_expired().await;
            if purged > 0 {
                println!("[reaper] Purged {} expired key(s) from memory", purged);
            }
        }
    });

    let addr = "127.0.0.1:6379";
    let listener = TcpListener::bind(addr).await?;
    println!("oxide-kv server listening on {}", addr);

    loop {
        let (socket, client_addr) = listener.accept().await?;
        println!("Client connected: {}", client_addr);

        let db_clone = db.clone();
        let aof_clone = aof.clone();
        let rdb_clone = rdb.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_client(socket, db_clone, aof_clone, rdb_clone).await {
                eprintln!("Connection error: {:?}", e);
            }
        });
    }
}

async fn handle_client(
    mut socket: TcpStream,
    db: Db,
    aof: Aof,
    rdb: RdbSaver,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut buffer = BytesMut::with_capacity(4096);

    loop {
        loop {
            match try_parse_command(&buffer) {
                Ok(Some((args, consumed))) => {
                    let _ = buffer.split_to(consumed);
                    if args.is_empty() {
                        continue;
                    }
                    let response = execute_command(&args, &db, &aof, &rdb).await;
                    socket.write_all(&response.serialize()).await?;
                }
                Ok(None) => break,
                Err(err) => {
                    let err_frame = Value::Error(err).serialize();
                    let _ = socket.write_all(&err_frame).await;
                    // Close the connection on protocol error so desynchronized bytes
                    // cannot corrupt subsequent frames.
                    return Ok(());
                }
            }
        }

        if buffer.len() > MAX_CLIENT_BUFFER {
            let err_frame =
                Value::Error("Protocol error: client buffer limit exceeded".to_string())
                    .serialize();
            let _ = socket.write_all(&err_frame).await;
            return Ok(());
        }

        let bytes_read = socket.read_buf(&mut buffer).await?;
        if bytes_read == 0 {
            break;
        }
    }
    Ok(())
}

async fn execute_command(args: &[String], db: &Db, aof: &Aof, rdb: &RdbSaver) -> Value {
    let cmd = args[0].to_uppercase();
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
                db.set(args[1].clone(), args[2].clone()).await;
                let _ = aof.append_command(args).await;
                Value::SimpleString("OK".to_string())
            } else if args.len() == 5 && args[3].eq_ignore_ascii_case("EX") {
                match args[4].parse::<u64>() {
                    Ok(sec) => {
                        db.set_with_ttl(args[1].clone(), args[2].clone(), Some(sec))
                            .await;
                        let _ = aof.append_command(args).await;
                        Value::SimpleString("OK".to_string())
                    }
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
                let len = db.append(args[1].clone(), args[2].clone()).await;
                let _ = aof.append_command(args).await;
                Value::Integer(len)
            }
        }
        "DEL" => {
            if args.len() < 2 {
                Value::Error("wrong number of arguments for 'del' command".to_string())
            } else {
                let deleted = db.del(&args[1..]).await;
                if deleted > 0 {
                    let _ = aof.append_command(args).await;
                }
                Value::Integer(deleted)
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
                match db.incr(args[1].clone()).await {
                    Ok(val) => {
                        let _ = aof.append_command(args).await;
                        Value::Integer(val)
                    }
                    Err(err) => Value::Error(err.to_string()),
                }
            }
        }
        "INCRBY" => {
            if args.len() != 3 {
                Value::Error("wrong number of arguments for 'incrby' command".to_string())
            } else {
                match args[2].parse::<i64>() {
                    Ok(delta) => match db.incrby(args[1].clone(), delta).await {
                        Ok(val) => {
                            let _ = aof.append_command(args).await;
                            Value::Integer(val)
                        }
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
                match db.decr(args[1].clone()).await {
                    Ok(val) => {
                        let _ = aof.append_command(args).await;
                        Value::Integer(val)
                    }
                    Err(err) => Value::Error(err.to_string()),
                }
            }
        }
        "DECRBY" => {
            if args.len() != 3 {
                Value::Error("wrong number of arguments for 'decrby' command".to_string())
            } else {
                match args[2].parse::<i64>() {
                    Ok(delta) => match db.decrby(args[1].clone(), delta).await {
                        Ok(val) => {
                            let _ = aof.append_command(args).await;
                            Value::Integer(val)
                        }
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
                    Ok(sec) => {
                        let res = db.expire(&args[1], sec).await;
                        if res == 1 {
                            let _ = aof.append_command(args).await;
                        }
                        Value::Integer(res)
                    }
                    Err(_) => Value::Error("value is not an integer or out of range".to_string()),
                }
            }
        }
        "PERSIST" => {
            if args.len() != 2 {
                Value::Error("wrong number of arguments for 'persist' command".to_string())
            } else {
                let res = db.persist(&args[1]).await;
                if res == 1 {
                    let _ = aof.append_command(args).await;
                }
                Value::Integer(res)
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
                match rdb.bgsave(db).await {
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
        "FLUSHDB" => {
            db.flushdb().await;
            let _ = aof.append_command(args).await;
            Value::SimpleString("OK".to_string())
        }
        "MSET" => {
            if args.len() < 3 || (args.len() - 1) % 2 != 0 {
                Value::Error("wrong number of arguments for 'mset' command".to_string())
            } else {
                let pairs: Vec<(String, String)> = args[1..]
                    .chunks_exact(2)
                    .map(|c| (c[0].clone(), c[1].clone()))
                    .collect();
                db.mset(&pairs).await;
                let _ = aof.append_command(args).await;
                Value::SimpleString("OK".to_string())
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

    #[tokio::test]
    async fn bgsave_command_returns_redis_standard_response() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let aof_path = std::env::temp_dir().join(format!("oxide_kv_cmd_{}.aof", nanos));
        let rdb_path = std::env::temp_dir().join(format!("oxide_kv_cmd_{}.rdb", nanos));

        let db = Db::new();
        db.set("hello".into(), "world".into()).await;
        let aof = Aof::new(&aof_path).await.unwrap();
        let rdb = RdbSaver::new(&rdb_path);

        let resp = execute_command(&["BGSAVE".to_string()], &db, &aof, &rdb).await;
        assert_eq!(resp.serialize(), b"+Background saving started\r\n");

        // Wait briefly for the detached background save to finish cleanly.
        for _ in 0..50 {
            if !rdb.is_saving() && rdb_path.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(rdb_path.exists());

        let _ = std::fs::remove_file(&aof_path);
        let _ = std::fs::remove_file(&rdb_path);
    }

    #[tokio::test]
    async fn handle_client_handles_partial_reads_and_oversized_bulk_bailout() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let aof_path = std::env::temp_dir().join(format!("oxide_kv_tcp_{}.aof", nanos));
        let rdb_path = std::env::temp_dir().join(format!("oxide_kv_tcp_{}.rdb", nanos));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let db = Db::new();
        let aof = Aof::new(&aof_path).await.unwrap();
        let rdb = RdbSaver::new(&rdb_path);

        // Connection 1: send a RESP command split across multiple partial TCP writes.
        let server_task = tokio::spawn({
            let db = db.clone();
            let aof = aof.clone();
            let rdb = rdb.clone();
            async move {
                let (sock, _) = listener.accept().await.unwrap();
                handle_client(sock, db, aof.clone(), rdb.clone()).await.unwrap();
                let (sock2, _) = listener.accept().await.unwrap();
                handle_client(sock2, Db::new(), aof, rdb).await.unwrap();
            }
        });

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

        // Connection 2: send an oversized bulk length header -> early error & clean close.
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
        let _ = std::fs::remove_file(&aof_path);
        let _ = std::fs::remove_file(&rdb_path);
    }
}
