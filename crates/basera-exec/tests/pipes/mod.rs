//! Pipe attach and port checks both tiers run against a real sandbox.

use basera_platform::{
    ExecLimits, ExecSpec, Isolator, PipeHandle, PlatformError, Signal, WorkerId,
};
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn spec(program: &str, args: &[&str]) -> ExecSpec {
    ExecSpec {
        program: program.into(),
        args: args.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    }
}

pub async fn pipe(rt: &dyn Isolator, w: &WorkerId, program: &str, args: &[&str]) -> PipeHandle {
    rt.pipe(w, &spec(program, args)).await.expect("pipe")
}

async fn exec(rt: &dyn Isolator, w: &WorkerId, script: &str) -> basera_platform::ExecOutput {
    rt.exec(
        w,
        &spec("sh", &["-c", script]),
        ExecLimits::default(),
        Default::default(),
    )
    .await
    .expect("exec")
}

/// Deterministic noise: every byte value, nothing a pipe could mistake for text.
fn noise(len: usize) -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Reads to the end, or panics after `within`.
async fn read_all(r: &mut (dyn tokio::io::AsyncRead + Send + Unpin), within: Duration) -> Vec<u8> {
    let mut out = Vec::new();
    tokio::time::timeout(within, r.read_to_end(&mut out))
        .await
        .expect("output ends")
        .unwrap();
    out
}

/// `MiB` of binary data through `cat` and back, written and read at once, and into a file
/// whose digest the agent computes: the same bytes every way.
pub async fn round_trips_binary_data(rt: &dyn Isolator, w: &WorkerId, mib: usize) {
    let data = noise(mib << 20);
    let want = hex(&Sha256::digest(&data));
    let started = Instant::now();
    let h = pipe(rt, w, "cat", &[]).await;
    let PipeHandle {
        mut stdin,
        mut stdout,
        exit,
        ..
    } = h;
    let sent = data.clone();
    let writer = tokio::spawn(async move {
        for part in sent.chunks(256 << 10) {
            stdin.write_all(part).await.unwrap();
        }
        // Dropping stdin is the end of input.
    });
    let mut hasher = Sha256::new();
    let mut n = 0usize;
    let mut buf = vec![0u8; 64 << 10];
    loop {
        let got = tokio::time::timeout(Duration::from_secs(60), stdout.read(&mut buf))
            .await
            .expect("output keeps coming")
            .unwrap();
        if got == 0 {
            break;
        }
        hasher.update(&buf[..got]);
        n += got;
    }
    writer.await.unwrap();
    assert_eq!(n, data.len(), "every byte came back");
    assert_eq!(hex(&hasher.finalize()), want);
    let status = exit.await.unwrap();
    assert_eq!((status.code, status.signal), (0, None));
    let secs = started.elapsed().as_secs_f64();
    eprintln!(
        "MEASURE pipe_cat_mib={mib} secs={secs:.2} mib_per_s={:.0}",
        mib as f64 / secs
    );
    let h = pipe(rt, w, "sh", &["-c", "cat > /workspace/piped.bin"]).await;
    let PipeHandle {
        mut stdin, exit, ..
    } = h;
    stdin.write_all(&data).await.unwrap();
    drop(stdin);
    assert_eq!(exit.await.unwrap().code, 0);
    let out = exec(
        rt,
        w,
        "sha256sum /workspace/piped.bin; rm /workspace/piped.bin",
    )
    .await;
    assert!(out.stdout.starts_with(&want), "{} vs {want}", out.stdout);
}

/// Nobody reads the output: the program stops at a full pipe and its input stops being taken,
/// rather than either piling up anywhere.
pub async fn a_reader_that_stops_stops_the_program(rt: &dyn Isolator, w: &WorkerId) {
    let h = pipe(rt, w, "cat", &[]).await;
    let PipeHandle {
        mut stdin,
        stdout,
        signals,
        exit,
        ..
    } = h;
    let block = vec![7u8; 64 << 10];
    let mut written = 0usize;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), stdin.write_all(&block)).await {
            Ok(Ok(())) => written += block.len(),
            _ => break,
        }
    }
    assert!(
        written < 32 << 20,
        "{written} bytes taken with nobody reading: something buffers without bound"
    );
    drop((stdin, stdout, signals));
    let status = exit.await.unwrap();
    // Killed, or first stopped by its closed output: SIGPIPE, or EPIPE where that is ignored.
    assert!(
        matches!(status.signal, Some(9 | 13)) || (status.code, status.signal) == (1, None),
        "{status:?}"
    );
}

/// stdout and stderr stay apart, exit codes and signals come back, the end of input reaches the
/// program, and it runs as `exec` runs it.
pub async fn streams_codes_signals_and_input_end(rt: &dyn Isolator, w: &WorkerId) {
    let h = pipe(rt, w, "sh", &["-c", "echo out; echo err >&2; exit 7"]).await;
    let PipeHandle {
        mut stdout,
        mut stderr,
        exit,
        ..
    } = h;
    assert_eq!(
        read_all(&mut *stdout, Duration::from_secs(10)).await,
        b"out\n"
    );
    assert_eq!(
        read_all(&mut *stderr, Duration::from_secs(10)).await,
        b"err\n"
    );
    let status = exit.await.unwrap();
    assert_eq!((status.code, status.signal), (7, None));

    let h = pipe(rt, w, "sleep", &["1000"]).await;
    h.signals.send(Signal::Term).await.unwrap();
    let status = tokio::time::timeout(Duration::from_secs(10), h.exit)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((status.code, status.signal), (143, Some(15)));

    let h = pipe(rt, w, "wc", &["-c"]).await;
    let PipeHandle {
        mut stdin,
        mut stdout,
        exit,
        ..
    } = h;
    stdin.write_all(&noise(12345)).await.unwrap();
    drop(stdin);
    let out = read_all(&mut *stdout, Duration::from_secs(10)).await;
    assert_eq!(String::from_utf8_lossy(&out).trim(), "12345");
    assert_eq!(exit.await.unwrap().code, 0);

    let who = "id -u; id -g; echo $HOME; pwd; echo $PATH";
    let h = pipe(rt, w, "sh", &["-c", who]).await;
    let PipeHandle { mut stdout, .. } = h;
    let piped = read_all(&mut *stdout, Duration::from_secs(10)).await;
    assert_eq!(
        String::from_utf8_lossy(&piped),
        exec(rt, w, who).await.stdout,
        "the same user, environment and directory as exec"
    );

    let err = rt
        .pipe(w, &spec("no-such-program", &[]))
        .await
        .err()
        .unwrap();
    assert!(matches!(err, PlatformError::NotFound(_)), "{err}");
}

/// Dropping the handle, as a client that goes away does, kills the program.
pub async fn dropping_the_handle_kills_the_program(rt: &dyn Isolator, w: &WorkerId) {
    let h = pipe(rt, w, "sh", &["-c", "echo $$; exec sleep 1000"]).await;
    let PipeHandle {
        stdin,
        mut stdout,
        stderr,
        signals,
        exit,
    } = h;
    let mut line = [0u8; 32];
    let n = tokio::time::timeout(Duration::from_secs(10), stdout.read(&mut line))
        .await
        .unwrap()
        .unwrap();
    let pid = String::from_utf8_lossy(&line[..n]).trim().to_owned();
    assert!(exec(rt, w, &format!("kill -0 {pid}")).await.exit_code == 0);
    drop((stdin, stdout, stderr, signals));
    let status = tokio::time::timeout(Duration::from_secs(10), exit)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.signal, Some(9));
    assert_ne!(
        exec(rt, w, &format!("kill -0 {pid}")).await.exit_code,
        0,
        "{pid} is gone"
    );
}

/// Commands done before their stdio is even paired (as scp and rsync send by the hundred)
/// report their exit, many at once: none is taken for one that never started.
pub async fn quick_commands_report_their_exits(rt: &dyn Isolator, w: &WorkerId) {
    for round in 0..4 {
        let runs = (0..50).map(|i| async move {
            let (program, args): (&str, &[&str]) = if i % 2 == 0 {
                ("true", &[])
            } else {
                ("test", &["-d", "/"])
            };
            let h = rt
                .pipe(w, &spec(program, args))
                .await
                .unwrap_or_else(|e| panic!("round {round}, {program}: {e}"));
            let PipeHandle {
                stdin,
                mut stdout,
                mut stderr,
                signals,
                exit,
            } = h;
            drop(stdin);
            read_all(&mut stdout, Duration::from_secs(30)).await;
            read_all(&mut stderr, Duration::from_secs(30)).await;
            let status = tokio::time::timeout(Duration::from_secs(30), exit)
                .await
                .expect("exits")
                .unwrap();
            drop(signals);
            (status.code, status.signal)
        });
        for got in futures_util::future::join_all(runs).await {
            assert_eq!(got, (0, None), "round {round}");
        }
    }
}

/// A port tunnel reaches only the agent's own loopback: not a server on the host's, nor one
/// another agent listens on.
pub async fn ports_reach_only_the_agents_own_loopback(
    rt: &dyn Isolator,
    a: &WorkerId,
    b: &WorkerId,
) {
    let host = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let host_port = host.local_addr().unwrap().port();
    let err = rt.connect_port(a, host_port).await.err().expect("refused");
    assert!(
        matches!(err, PlatformError::Refused(_)),
        "the host's port: {err}"
    );
    let out = exec(
        rt,
        b,
        "cd /workspace && (python3 -m http.server 8765 --bind 127.0.0.1 >/dev/null 2>&1 &)",
    )
    .await;
    assert_eq!(out.exit_code, 0, "{}", out.stderr);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match rt.connect_port(b, 8765).await {
            Ok(_) => break,
            Err(PlatformError::Refused(_)) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await
            }
            Err(e) => panic!("{e}"),
        }
    }
    let err = rt.connect_port(a, 8765).await.err().expect("refused");
    assert!(
        matches!(err, PlatformError::Refused(_)),
        "another agent's port: {err}"
    );
    drop(host);
}

/// A half-close reaches the server inside: one that reads to end of file, then answers.
pub async fn a_half_close_reaches_the_server_inside(rt: &dyn Isolator, w: &WorkerId) {
    let server = "import socket
s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(('127.0.0.1', 8766)); s.listen(1)
c, _ = s.accept(); n = 0
while True:
    b = c.recv(65536)
    if not b: break
    n += len(b)
c.sendall(b'%d bytes' % n); c.close()";
    let h = pipe(rt, w, "python3", &["-c", server]).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut s = loop {
        match rt.connect_port(w, 8766).await {
            Ok(s) => break s,
            Err(PlatformError::Refused(_)) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await
            }
            Err(e) => panic!("{e}"),
        }
    };
    s.write_all(&noise(100_000)).await.unwrap();
    s.shutdown().await.unwrap();
    let mut answer = String::new();
    tokio::time::timeout(Duration::from_secs(10), s.read_to_string(&mut answer))
        .await
        .expect("the server answers once it has read everything")
        .unwrap();
    assert_eq!(answer, "100000 bytes");
    assert_eq!(h.exit.await.unwrap().code, 0);
}
