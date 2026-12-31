use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct ServerGuard {
    child: Child,
}

impl Drop for ServerGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn temp_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("oxide_kv_e2e_{}_{}", label, nanos));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn free_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

fn encode_resp(args: &[&str]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("${}\r\n{}\r\n", a.len(), a).as_bytes());
    }
    out
}

fn send_cmd(stream: &mut TcpStream, args: &[&str]) -> String {
    let payload = encode_resp(args);
    stream.write_all(&payload).unwrap();
    stream.flush().unwrap();

    let mut buf = [0u8; 4096];
    let n = stream.read(&mut buf).unwrap();
    String::from_utf8_lossy(&buf[..n]).to_string()
}

fn spawn_server(
    addr: &str,
    rdb_path: &Path,
    aof_path: &Path,
    extra_env: &[(&str, &str)],
) -> ServerGuard {
    let bin = env!("CARGO_BIN_EXE_oxide-kv");
    let mut cmd = Command::new(bin);
    cmd.env("OXIDE_ADDR", addr)
        .env("OXIDE_RDB_PATH", rdb_path)
        .env("OXIDE_AOF_PATH", aof_path)
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    let child = cmd.spawn().expect("failed to spawn oxide-kv binary");
    ServerGuard { child }
}

fn connect_with_retry(addr: &str) -> TcpStream {
    for _ in 0..100 {
        if let Ok(stream) = TcpStream::connect(addr) {
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            return stream;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("server at {} failed to accept connections in time", addr);
}

#[test]
fn e2e_new_01_combined_rdb_aof_recovery_across_server_restarts() {
    let dir = temp_dir("new01");
    let rdb_path = dir.join("dump.rdb");
    let aof_path = dir.join("appendonly.aof");

    // Server instance 1: INCRBY 10, INCRBY 5, APPEND, BGSAVE, INCRBY 2, APPEND.
    {
        let addr = free_addr();
        let _server = spawn_server(&addr, &rdb_path, &aof_path, &[]);
        let mut client = connect_with_retry(&addr);

        assert_eq!(
            send_cmd(&mut client, &["INCRBY", "counter", "10"]),
            ":10\r\n"
        );
        assert_eq!(
            send_cmd(&mut client, &["INCRBY", "counter", "5"]),
            ":15\r\n"
        );
        assert_eq!(send_cmd(&mut client, &["APPEND", "msg", "hello"]), ":5\r\n");
        assert_eq!(
            send_cmd(&mut client, &["BGSAVE"]),
            "+Background saving started\r\n"
        );

        // Wait for background save to finish writing dump.rdb atomically.
        let tmp_path = dir.join("dump.rdb.tmp");
        let mut saved = false;
        for _ in 0..100 {
            if rdb_path.exists() && !tmp_path.exists() {
                saved = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(saved, "dump.rdb was not created within timeout");

        assert_eq!(
            send_cmd(&mut client, &["INCRBY", "counter", "2"]),
            ":17\r\n"
        );
        assert_eq!(
            send_cmd(&mut client, &["APPEND", "msg", "_world"]),
            ":11\r\n"
        );
    }

    // Server instance 2: recover from both dump.rdb and appendonly.aof.
    {
        let addr = free_addr();
        let _server = spawn_server(&addr, &rdb_path, &aof_path, &[]);
        let mut client = connect_with_retry(&addr);

        assert_eq!(send_cmd(&mut client, &["GET", "counter"]), "$2\r\n17\r\n");
        assert_eq!(
            send_cmd(&mut client, &["GET", "msg"]),
            "$11\r\nhello_world\r\n"
        );
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn e2e_new_03_eviction_recovery_equivalence_and_over_capacity_fail_closed() {
    let dir = temp_dir("new03");
    let rdb_path = dir.join("dump.rdb");
    let aof_path = dir.join("appendonly.aof");

    let env_cfg = [
        ("OXIDE_MAX_KEYS", "2"),
        ("OXIDE_EVICTION_POLICY", "allkeys-lru"),
    ];

    // Instance 1: SET A 1, SET B 2, GET A, SET C 3 -> live {A, C}, B evicted.
    {
        let addr = free_addr();
        let _server = spawn_server(&addr, &rdb_path, &aof_path, &env_cfg);
        let mut client = connect_with_retry(&addr);

        assert_eq!(send_cmd(&mut client, &["SET", "A", "1"]), "+OK\r\n");
        assert_eq!(send_cmd(&mut client, &["SET", "B", "2"]), "+OK\r\n");
        assert_eq!(send_cmd(&mut client, &["GET", "A"]), "$1\r\n1\r\n");
        assert_eq!(send_cmd(&mut client, &["SET", "C", "3"]), "+OK\r\n");

        assert_eq!(send_cmd(&mut client, &["GET", "A"]), "$1\r\n1\r\n");
        assert_eq!(send_cmd(&mut client, &["GET", "C"]), "$1\r\n3\r\n");
        assert_eq!(send_cmd(&mut client, &["GET", "B"]), "$-1\r\n");
    }

    // Instance 2: restart with same limits -> recovered {A, C}, B absent.
    {
        let addr = free_addr();
        let _server = spawn_server(&addr, &rdb_path, &aof_path, &env_cfg);
        let mut client = connect_with_retry(&addr);

        assert_eq!(send_cmd(&mut client, &["GET", "A"]), "$1\r\n1\r\n");
        assert_eq!(send_cmd(&mut client, &["GET", "C"]), "$1\r\n3\r\n");
        assert_eq!(send_cmd(&mut client, &["GET", "B"]), "$-1\r\n");
    }

    // Instance 3: restart with OXIDE_MAX_KEYS=1 -> must fail closed with non-zero exit.
    {
        let addr = free_addr();
        let bin = env!("CARGO_BIN_EXE_oxide-kv");
        let output = Command::new(bin)
            .env("OXIDE_ADDR", &addr)
            .env("OXIDE_RDB_PATH", &rdb_path)
            .env("OXIDE_AOF_PATH", &aof_path)
            .env("OXIDE_MAX_KEYS", "1")
            .env("OXIDE_EVICTION_POLICY", "allkeys-lru")
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("exceeds configured limits"));
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn e2e_p_06_fail_closed_on_corrupted_truncated_and_unreadable_files() {
    let dir = temp_dir("p06");
    let rdb_path = dir.join("dump.rdb");
    let aof_path = dir.join("appendonly.aof");
    let bin = env!("CARGO_BIN_EXE_oxide-kv");

    // 1. Truncated/corrupted AOF -> server refuses to start and leaves file intact.
    fs::write(&aof_path, b"OXAOF2 deadbeef 1 0 SET a 1").unwrap();
    let orig_bytes = fs::read(&aof_path).unwrap();
    let output = Command::new(bin)
        .env("OXIDE_ADDR", free_addr())
        .env("OXIDE_RDB_PATH", &rdb_path)
        .env("OXIDE_AOF_PATH", &aof_path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(fs::read(&aof_path).unwrap(), orig_bytes);

    // 2. Corrupted RDB -> server refuses to start.
    let _ = fs::remove_file(&aof_path);
    fs::write(&rdb_path, b"OXRDB002corruptedgarbagebytes1234567890").unwrap();
    let output = Command::new(bin)
        .env("OXIDE_ADDR", free_addr())
        .env("OXIDE_RDB_PATH", &rdb_path)
        .env("OXIDE_AOF_PATH", &aof_path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("FATAL"));

    // 3. Unreadable AOF (Unix permissions 000 when non-root) -> refuses to start.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::remove_file(&rdb_path);
        fs::write(&aof_path, b"").unwrap();
        fs::set_permissions(&aof_path, fs::Permissions::from_mode(0o000)).unwrap();

        // Only assert if the current OS user cannot read a 000 file (i.e., non-root).
        if fs::read(&aof_path).is_err() {
            let output = Command::new(bin)
                .env("OXIDE_ADDR", free_addr())
                .env("OXIDE_RDB_PATH", &rdb_path)
                .env("OXIDE_AOF_PATH", &aof_path)
                .output()
                .unwrap();
            assert!(!output.status.success());
        }
        let _ = fs::set_permissions(&aof_path, fs::Permissions::from_mode(0o644));
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn e2e_batch_3_2_deterministic_expiration_recovery_across_server_restarts() {
    let dir = temp_dir("b32_ttl");
    let rdb_path = dir.join("dump.rdb");
    let aof_path = dir.join("appendonly.aof");

    // Instance 1: exercise TTL-R01, TTL-R02, TTL-R03, TTL-R04, TTL-R05, and TTL-R06 over real TCP.
    {
        let addr = free_addr();
        let _server = spawn_server(&addr, &rdb_path, &aof_path, &[]);
        let mut client = connect_with_retry(&addr);

        // TTL-R01: SET EX -> PERSIST before original deadline.
        assert_eq!(
            send_cmd(&mut client, &["SET", "session", "active", "EX", "1"]),
            "+OK\r\n"
        );
        assert_eq!(send_cmd(&mut client, &["PERSIST", "session"]), ":1\r\n");

        // TTL-R02: SET EX -> INCRBY before expiration.
        assert_eq!(
            send_cmd(&mut client, &["SET", "counter", "100", "EX", "1"]),
            "+OK\r\n"
        );
        assert_eq!(
            send_cmd(&mut client, &["INCRBY", "counter", "5"]),
            ":105\r\n"
        );

        // TTL-R03: SET EX -> DECRBY before expiration.
        assert_eq!(
            send_cmd(&mut client, &["SET", "down", "100", "EX", "1"]),
            "+OK\r\n"
        );
        assert_eq!(send_cmd(&mut client, &["DECRBY", "down", "5"]), ":95\r\n");

        // TTL-R04: SET EX -> APPEND before expiration.
        assert_eq!(
            send_cmd(&mut client, &["SET", "note", "hello", "EX", "1"]),
            "+OK\r\n"
        );
        assert_eq!(
            send_cmd(&mut client, &["APPEND", "note", "_world"]),
            ":11\r\n"
        );

        // TTL-R05: SET EX -> extend TTL with EXPIRE 60 before old deadline passes.
        assert_eq!(
            send_cmd(&mut client, &["SET", "tok", "v1", "EX", "1"]),
            "+OK\r\n"
        );
        assert_eq!(send_cmd(&mut client, &["EXPIRE", "tok", "60"]), ":1\r\n");

        // TTL-R06: SET EX -> BGSAVE -> PERSIST after snapshot, before old deadline passes.
        assert_eq!(
            send_cmd(&mut client, &["SET", "snap_sess", "active", "EX", "1"]),
            "+OK\r\n"
        );
        assert_eq!(
            send_cmd(&mut client, &["BGSAVE"]),
            "+Background saving started\r\n"
        );
        let tmp_path = dir.join("dump.rdb.tmp");
        let mut saved = false;
        for _ in 0..100 {
            if rdb_path.exists() && !tmp_path.exists() {
                saved = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(saved, "dump.rdb was not created before TTL elapsed");
        assert_eq!(send_cmd(&mut client, &["PERSIST", "snap_sess"]), ":1\r\n");
    }

    // Wait past all original 1-second expiration deadlines.
    std::thread::sleep(Duration::from_millis(1250));

    // Instance 2: restart server and verify deterministic expiration recovery.
    {
        let addr = free_addr();
        let _server = spawn_server(&addr, &rdb_path, &aof_path, &[]);
        let mut client = connect_with_retry(&addr);

        // TTL-R01: persisted session survives.
        assert_eq!(
            send_cmd(&mut client, &["GET", "session"]),
            "$6\r\nactive\r\n"
        );
        assert_eq!(send_cmd(&mut client, &["TTL", "session"]), ":-1\r\n");

        // TTL-R02: pre-expiry INCRBY expires cleanly (must NOT become permanent 5).
        assert_eq!(send_cmd(&mut client, &["GET", "counter"]), "$-1\r\n");
        assert_eq!(send_cmd(&mut client, &["TTL", "counter"]), ":-2\r\n");

        // TTL-R03: pre-expiry DECRBY expires cleanly (must NOT become permanent -5).
        assert_eq!(send_cmd(&mut client, &["GET", "down"]), "$-1\r\n");
        assert_eq!(send_cmd(&mut client, &["TTL", "down"]), ":-2\r\n");

        // TTL-R04: pre-expiry APPEND expires cleanly (must NOT become permanent "_world").
        assert_eq!(send_cmd(&mut client, &["GET", "note"]), "$-1\r\n");

        // TTL-R05: extended token remains active with positive TTL.
        assert_eq!(send_cmd(&mut client, &["GET", "tok"]), "$2\r\nv1\r\n");
        let ttl_resp = send_cmd(&mut client, &["TTL", "tok"]);
        let ttl_secs: i64 = ttl_resp
            .trim()
            .strip_prefix(':')
            .expect("TTL integer reply")
            .parse()
            .unwrap();
        assert!(
            ttl_secs > 30,
            "expected extended TTL > 30s, got {}",
            ttl_secs
        );

        // TTL-R06: snapshotted expiring key persisted after BGSAVE survives.
        assert_eq!(
            send_cmd(&mut client, &["GET", "snap_sess"]),
            "$6\r\nactive\r\n"
        );
        assert_eq!(send_cmd(&mut client, &["TTL", "snap_sess"]), ":-1\r\n");
    }

    let _ = fs::remove_dir_all(&dir);
}
