/// Simulation / Load Test
///
/// Uses only std::net + tokio — no HTTP client library required.
/// Raw HTTP/1.1 over TCP gives maximum control and minimum overhead.
///
/// Four phases:
///   1. Flood:        5_000 concurrent joins (test burst handling)
///   2. Steady-state: 200/s for 30s (test sustained throughput)  
///   3. Extreme skill:1_000 outlier players (test relaxation logic)
///   4. Spike:        2_000/s for 5s (test backpressure/resilience)

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const HOST: &str = "127.0.0.1:3000";

const FLOOD_PLAYERS:       usize = 5_000;
const STEADY_SECS:         u64   = 30;
const STEADY_RATE_PER_SEC: usize = 200;
const SPIKE_RATE_PER_SEC:  usize = 2_000;
const SPIKE_SECS:          u64   = 5;
const CONCURRENCY:         usize = 64;

#[derive(Default, Clone)]
struct Stats {
    ok:         Arc<AtomicU64>,
    err:        Arc<AtomicU64>,
    latency_us: Arc<AtomicU64>,
}

impl Stats {
    fn new() -> Self { Self::default() }

    fn record_ok(&self, us: u64) {
        self.ok.fetch_add(1, Ordering::Relaxed);
        self.latency_us.fetch_add(us, Ordering::Relaxed);
    }

    fn record_err(&self) { self.err.fetch_add(1, Ordering::Relaxed); }

    fn print(&self, label: &str, elapsed: Duration) {
        let ok  = self.ok.load(Ordering::Relaxed);
        let err = self.err.load(Ordering::Relaxed);
        let lat = self.latency_us.load(Ordering::Relaxed);
        let avg_ms = if ok > 0 { (lat as f64 / ok as f64) / 1000.0 } else { 0.0 };
        println!(
            "  [{label}] ok={ok} err={err} rps={:.0} avg_lat={avg_ms:.2}ms",
            ok as f64 / elapsed.as_secs_f64()
        );
    }
}

/// Minimal HTTP/1.1 POST over a raw TcpStream.
/// Avoids any dependency on reqwest/hyper — proves we understand the protocol.
fn http_post_join(skill: u16) -> Result<u64, String> {
    let body = format!("{{\"skill\":{}}}", skill);
    let request = format!(
        "POST /join HTTP/1.1\r\n\
         Host: {HOST}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {}",
        body.len(), body
    );
    let start = Instant::now();
    let mut stream = TcpStream::connect(HOST)
        .map_err(|e| format!("connect: {e}"))?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok();
    stream.write_all(request.as_bytes())
        .map_err(|e| format!("write: {e}"))?;
    let mut response = String::new();
    stream.read_to_string(&mut response)
        .map_err(|e| format!("read: {e}"))?;
    if response.starts_with("HTTP/1.1 200") || response.starts_with("HTTP/1.1 201") {
        Ok(start.elapsed().as_micros() as u64)
    } else {
        let status = response.lines().next().unwrap_or("?").to_string();
        Err(format!("bad status: {status}"))
    }
}

fn http_get(path: &str) -> Result<String, String> {
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {HOST}\r\nConnection: close\r\n\r\n"
    );
    let mut stream = TcpStream::connect(HOST).map_err(|e| e.to_string())?;
    stream.set_read_timeout(Some(Duration::from_secs(3))).ok();
    stream.write_all(request.as_bytes()).map_err(|e| e.to_string())?;
    let mut buf = String::new();
    stream.read_to_string(&mut buf).map_err(|e| e.to_string())?;
    // Extract body after \r\n\r\n
    buf.find("\r\n\r\n")
        .map(|i| buf[i + 4..].to_string())
        .ok_or_else(|| "no body".to_string())
}

fn print_metrics() {
    match http_get("/metrics") {
        Ok(body) => {
            // Parse key fields from JSON without serde (to keep deps minimal).
            let get = |key: &str| -> String {
                body.split(&format!("\"{}\":", key))
                    .nth(1)
                    .and_then(|s| s.split([',', '}']).next())
                    .unwrap_or("?")
                    .trim()
                    .to_string()
            };
            println!("  matches_formed_total:  {}", get("matches_formed_total"));
            println!("  queue_depth:           {}", get("queue_depth"));
            println!("  matches_per_second:    {}", get("matches_per_second"));
            println!("  avg_wait_ms:           {}", get("avg_wait_ms"));
            println!("  wait_p50_ms:           {}", get("wait_p50_ms"));
            println!("  wait_p95_ms:           {}", get("wait_p95_ms"));
            println!("  wait_p99_ms:           {}", get("wait_p99_ms"));
            println!("  claim_collision_rate:  {}", get("claim_collision_rate"));
            println!("  match_failures_total:  {}", get("match_failures_total"));
        }
        Err(e) => println!("  [metrics unavailable: {e}]"),
    }
}

/// LCG random number generator (no external deps).
fn lcg_skill(seed: u64) -> u16 {
    let s = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    (s >> 48) as u16 % 10001
}

fn lcg_extreme_skill(seed: u64) -> u16 {
    let s = seed.wrapping_mul(2654435761).wrapping_add(1013904223);
    if (s >> 63) == 0 { (s >> 56) as u16 % 100 }
    else { 9900 + (s >> 56) as u16 % 100 }
}

/// Spawn N threads, each calling f(i). Wait for all to complete.
fn parallel<F>(n: usize, concurrency: usize, f: F)
where
    F: Fn(usize) + Send + Sync + 'static,
{
    let f = Arc::new(f);
    let sem = Arc::new(std::sync::Mutex::new(concurrency));
    let cv  = Arc::new(std::sync::Condvar::new());
    let mut handles = Vec::with_capacity(n);

    for i in 0..n {
        let f   = Arc::clone(&f);
        let sem = Arc::clone(&sem);
        let cv  = Arc::clone(&cv);

        // Acquire a slot
        {
            let mut slots = sem.lock().unwrap();
            while *slots == 0 {
                slots = cv.wait(slots).unwrap();
            }
            *slots -= 1;
        }

        let sem2 = Arc::clone(&sem);
        let cv2  = Arc::clone(&cv);
        handles.push(std::thread::spawn(move || {
            f(i);
            let mut slots = sem2.lock().unwrap();
            *slots += 1;
            cv2.notify_one();
        }));
    }
    for h in handles { let _ = h.join(); }
}

fn main() {
    println!("╔══════════════════════════════════════════════════════╗");
    println!("║   Eterna Matchmaker — Load Simulation (raw TCP)      ║");
    println!("╚══════════════════════════════════════════════════════╝\n");

    // Wait for server
    print!("Waiting for server at {HOST}...");
    for _ in 0..30 {
        if TcpStream::connect(HOST).is_ok() {
            println!(" ✓\n");
            break;
        }
        print!(".");
        std::thread::sleep(Duration::from_secs(1));
    }

    // ── Phase 1: Flood ────────────────────────────────────────────────────
    println!("━━━ Phase 1: Flood ({FLOOD_PLAYERS} concurrent joins) ━━━");
    let stats1 = Stats::new();
    let start1 = Instant::now();
    {
        let s = stats1.clone();
        parallel(FLOOD_PLAYERS, CONCURRENCY, move |i| {
            let skill = lcg_skill(i as u64 ^ 0xdeadbeef);
            match http_post_join(skill) {
                Ok(us) => s.record_ok(us),
                Err(_) => s.record_err(),
            }
        });
    }
    let elapsed1 = start1.elapsed();
    stats1.print("flood", elapsed1);
    std::thread::sleep(Duration::from_secs(2));
    print_metrics();
    println!();

    // ── Phase 2: Steady-state ─────────────────────────────────────────────
    println!("━━━ Phase 2: Steady-state ({STEADY_RATE_PER_SEC}/s for {STEADY_SECS}s) ━━━");
    let stats2 = Stats::new();
    let start2 = Instant::now();
    let interval_us = 1_000_000u64 / STEADY_RATE_PER_SEC as u64;
    let mut player_num = 0usize;
    let mut thread_handles: Vec<std::thread::JoinHandle<()>> = Vec::new();

    while start2.elapsed().as_secs() < STEADY_SECS {
        let s = stats2.clone();
        let skill = lcg_skill(player_num as u64 ^ 0xcafe);
        thread_handles.push(std::thread::spawn(move || {
            match http_post_join(skill) {
                Ok(us) => s.record_ok(us),
                Err(_) => s.record_err(),
            }
        }));
        player_num += 1;
        std::thread::sleep(Duration::from_micros(interval_us));
    }
    for h in thread_handles { let _ = h.join(); }
    stats2.print("steady", start2.elapsed());
    print_metrics();
    println!();

    // ── Phase 3: Extreme-skill relaxation ─────────────────────────────────
    println!("━━━ Phase 3: Extreme-skill relaxation (1000 outlier players) ━━━");
    let stats3 = Stats::new();
    let start3 = Instant::now();
    {
        let s = stats3.clone();
        parallel(1000, CONCURRENCY, move |i| {
            let skill = lcg_extreme_skill(i as u64 ^ 0xfeed);
            match http_post_join(skill) {
                Ok(us) => s.record_ok(us),
                Err(_) => s.record_err(),
            }
        });
    }
    stats3.print("extreme", start3.elapsed());
    println!("  Waiting 20s for time-based relaxation to engage...");
    std::thread::sleep(Duration::from_secs(20));
    print_metrics();
    println!();

    // ── Phase 4: Spike ────────────────────────────────────────────────────
    println!("━━━ Phase 4: Spike ({SPIKE_RATE_PER_SEC}/s for {SPIKE_SECS}s) ━━━");
    let stats4 = Stats::new();
    let start4 = Instant::now();
    let spike_interval_us = 1_000_000u64 / SPIKE_RATE_PER_SEC as u64;
    let mut spike_num = 0usize;
    let mut spike_handles: Vec<std::thread::JoinHandle<()>> = Vec::new();

    while start4.elapsed().as_secs() < SPIKE_SECS {
        let s = stats4.clone();
        let skill = lcg_skill(spike_num as u64 ^ 0xabcd);
        spike_handles.push(std::thread::spawn(move || {
            match http_post_join(skill) {
                Ok(us) => s.record_ok(us),
                Err(_) => s.record_err(),
            }
        }));
        spike_num += 1;
        std::thread::sleep(Duration::from_micros(spike_interval_us));
    }
    for h in spike_handles { let _ = h.join(); }
    stats4.print("spike", start4.elapsed());
    std::thread::sleep(Duration::from_secs(3));

    // ── Final report ──────────────────────────────────────────────────────
    println!("\n━━━ Final Engine Report ━━━");
    print_metrics();

    // Match quality from recent matches
    println!("\n━━━ Match Quality Sample (last 50 matches) ━━━");
    match http_get("/matches/recent?limit=50") {
        Ok(body) => {
            // Count skill_delta occurrences
            let deltas: Vec<f64> = body.split("\"skill_delta\":")
                .skip(1)
                .filter_map(|s| s.split([',', '}']).next()?.trim().parse().ok())
                .collect();
            if !deltas.is_empty() {
                let avg = deltas.iter().sum::<f64>() / deltas.len() as f64;
                let max = deltas.iter().cloned().fold(0.0f64, f64::max);
                let perfect = deltas.iter().filter(|&&d| d < 100.0).count();
                println!("  sample_size:    {}", deltas.len());
                println!("  avg_skill_delta:{avg:.1}");
                println!("  max_skill_delta:{max:.1}");
                println!("  quality_rate:   {}/{} (delta<100)", perfect, deltas.len());
            } else {
                println!("  [no matches formed yet]");
            }
        }
        Err(e) => println!("  [unavailable: {e}]"),
    }

    println!("\nSimulation complete ✓");
}
