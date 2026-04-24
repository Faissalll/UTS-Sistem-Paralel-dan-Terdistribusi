use reqwest::blocking::Client;
use serde_json::{json, Value};
use std::time::Instant;
use uuid::Uuid;
use chrono::Utc;

use rand::{Rng, seq::SliceRandom};

fn main() {
    let args: Vec<String> = std::env::args().collect();

    let base_url = get_arg(&args, "--url")
        .unwrap_or_else(|| "http://localhost:8080".into());

    let total: usize = get_arg(&args, "--total")
        .and_then(|v| v.parse().ok())
        .unwrap_or(5000);

    let dup_ratio: f64 = get_arg(&args, "--dup-ratio")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.2);

    let batch_size: usize = get_arg(&args, "--batch-size")
        .and_then(|v| v.parse().ok())
        .unwrap_or(100);

    println!("[CONFIG] URL: {base_url}");
    println!("[CONFIG] Total: {total}");
    println!("[CONFIG] Dup Ratio: {dup_ratio}");
    println!("[CONFIG] Batch Size: {batch_size}");

    let mut n_unique = (total as f64 * (1.0 - dup_ratio)).floor() as usize;

    if total > 0 && n_unique == 0 {
        n_unique = 1;
    }

    let n_dup = total.saturating_sub(n_unique);

    println!("[CONFIG] Unique Events: {n_unique}");
    println!("[CONFIG] Duplicate Events: {n_dup}");

    let client = Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .unwrap();

    wait_for_aggregator(&client, &base_url, 10);

    println!("\n[STEP] Generating events...");

    let unique_ids: Vec<String> = (0..n_unique)
        .map(|_| Uuid::new_v4().to_string())
        .collect();

    let mut rng = rand::thread_rng();

    let dup_ids: Vec<String> = (0..n_dup)
        .map(|_| {
            if unique_ids.is_empty() {
                Uuid::new_v4().to_string()
            } else {
                unique_ids[rng.gen_range(0..unique_ids.len())].clone()
            }
        })
        .collect();

    let mut all_ids = [unique_ids, dup_ids].concat();

    if !all_ids.is_empty() {
        all_ids.shuffle(&mut rng);
    }

    let events: Vec<_> = all_ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            json!({
                "topic": format!("logs.service-{}", i % 5),
                "event_id": id,
                "timestamp": Utc::now().to_rfc3339(),
                "source": "publisher",
                "payload": {
                    "index": i
                }
            })
        })
        .collect();

    println!(
        "[DEBUG] unique={}, dup={}, total={}",
        n_unique,
        n_dup,
        events.len()
    );

    println!("\n[STEP] Sending batches...\n");

    let start = Instant::now();
    let mut sent = 0usize;
    let mut batch_num = 0usize;

    for chunk in events.chunks(batch_size) {
        batch_num += 1;

        let sample_ids: Vec<String> = chunk
            .iter()
            .filter_map(|e| e.get("event_id")?.as_str().map(|s| s.to_string()))
            .take(3)
            .collect();

        println!(
            "[BATCH {}] size={} sample={:?}",
            batch_num,
            chunk.len(),
            sample_ids
        );

        match client
            .post(format!("{base_url}/publish"))
            .json(&chunk)
            .send()
        {
            Ok(r) if r.status().is_success() => {
                sent += chunk.len();
                println!("  ✓ sent {}/{}", sent, total);
            }
            Ok(r) => eprintln!("  ✗ HTTP {}", r.status()),
            Err(e) => eprintln!("  ✗ error {}", e),
        }
    }

    let elapsed = start.elapsed();

    println!("\n=== DONE ===");
    println!("Sent: {}/{}", sent, total);
    println!("Time: {:.2?}", elapsed);
    println!("TPS: {:.0}", sent as f64 / elapsed.as_secs_f64());

    println!("\n[WAIT] Waiting for aggregator to process events...");
    std::thread::sleep(std::time::Duration::from_millis(2000));

    println!("\n[STATS]");
    match client.get(format!("{base_url}/stats")).send() {
        Ok(r) => {
            match r.json::<Value>() {
                Ok(stats) => {
                    let received = stats.get("received").and_then(|v| v.as_u64()).unwrap_or(0);
                    let unique = stats.get("unique_processed").and_then(|v| v.as_u64()).unwrap_or(0);
                    let duplicate = stats.get("duplicate_dropped").and_then(|v| v.as_u64()).unwrap_or(0);
                    let topics = stats.get("topics").and_then(|v| v.as_array()).map(|v| v.len()).unwrap_or(0);
                    let uptime = stats.get("uptime").and_then(|v| v.as_f64()).unwrap_or(0.0);

                    println!("  Received: {}", received);
                    println!("  Unique: {}", unique);
                    println!("  Duplicate: {}", duplicate);
                    println!("  Topics: {}", topics);
                    println!("  Uptime: {:.2}s", uptime);
                }
                Err(e) => println!("error: {}", e),
            }
        }
        Err(e) => println!("error: {}", e),
    }
}

fn wait_for_aggregator(client: &Client, base_url: &str, retries: u32) {
    for i in 0..retries {
        match client.get(format!("{base_url}/health")).send() {
            Ok(r) if r.status().is_success() => {
                println!("Aggregator ready!");
                return;
            }
            Ok(r) => println!("not ready {} ({}/{})", r.status(), i + 1, retries),
            Err(e) => println!("waiting... ({})", e),
        }

        std::thread::sleep(std::time::Duration::from_secs(2));
    }

    panic!("aggregator not ready");
}

fn get_arg(args: &[String], flag: &str) -> Option<String> {
    args.windows(2)
        .find(|w| w[0] == flag)
        .map(|w| w[1].clone())
}