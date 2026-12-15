use crate::models::{BusEvent, BusState, BusTelemetry, InfluxConfig, SharedState};
use std::collections::VecDeque;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::{interval, MissedTickBehavior};

fn escape_measurement(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' | ',' | ' ' => {
                out.push('\\');
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    out
}

fn escape_tag_value(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' | ',' | '=' | ' ' => {
                out.push('\\');
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    out
}

fn format_lines(measurement: &str, t: &BusTelemetry) -> Vec<String> {
    let mut lines = Vec::with_capacity(t.sensors.len() + 1);
    let lost_flag = if t.state == BusState::BusLost { 1 } else { 0 };
    lines.push(format!(
        "onewire_bus_status bus_lost={}i,sensors_found={}i,crc_errors={}i,missing_sensors={}i {}",
        lost_flag, t.total_found, t.crc_errors_in_cycle, t.missing_sensors_in_cycle, t.timestamp_ns
    ));
    let meas_esc = escape_measurement(measurement);
    for s in &t.sensors {
        let name_esc = escape_tag_value(&s.name);
        lines.push(format!("{},rom={},name={} temp={:.2} {}", meas_esc, s.rom, name_esc, s.temp_c, t.timestamp_ns));
    }
    lines
}

pub async fn run_influx(cfg: InfluxConfig, idx: usize, state: Arc<SharedState>, mut rx: broadcast::Receiver<BusEvent>) {
    let target = &state.influx_targets[idx];
    if !cfg.enabled {
        target.ok.store(false, Relaxed);
        return;
    }

    let client = match reqwest::Client::builder().timeout(Duration::from_secs(5)).build() {
        Ok(c) => c,
        Err(e) => {
            target.ok.store(false, Relaxed);
            let msg = format!("Failed to init InfluxDB HTTP client [{}]: {e}", cfg.name);
            eprintln!("{msg}");
            let _ = state.events_tx.send(BusEvent::Alert { level: "CRIT".into(), message: msg });
            return;
        }
    };

    let base = cfg.url.trim_end_matches('/');
    let write_url = format!("{}/write?db={}", base, cfg.database);
    let mut ring: VecDeque<String> = VecDeque::with_capacity(cfg.ring_capacity);

    let mut ticker = interval(Duration::from_secs(cfg.flush_interval_sec));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let mut retry_ticker = interval(Duration::from_secs(5));
    retry_ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        let mut flush_now = false;
        tokio::select! {
            res = rx.recv() => match res {
                Ok(BusEvent::Telemetry(t)) => {
                    if t.urgent { flush_now = true; }
                    for line in format_lines(&cfg.measurement, &t) {
                        if ring.len() >= cfg.ring_capacity {
                            ring.pop_front();
                            target.dropped_total.fetch_add(1, Relaxed);
                        }
                        ring.push_back(line);
                    }
                    target.ring_used.store(ring.len(), Relaxed);
                }
                Ok(BusEvent::Alert { message, .. }) if message == "FLUSH_NOW" => { flush_now = true; }
                Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => break,
                _ => {}
            },
            _ = ticker.tick() => {
                flush_now = !ring.is_empty();
            }
            _ = retry_ticker.tick() => {
                if !target.ok.load(Relaxed) && !ring.is_empty() {
                    flush_now = true;
                }
            }
        }

        if flush_now && !ring.is_empty() {
            let mut body = ring.iter().cloned().collect::<Vec<_>>().join("\n");
            body.push('\n');

            let mut req = client.post(&write_url);
            if !cfg.username.is_empty() {
                req = req.basic_auth(&cfg.username, Some(&cfg.password));
            }

            match req.body(body).send().await {
                Ok(resp) if resp.status().is_success() => {
                    ring.clear();
                    target.ring_used.store(0, Relaxed);
                    target.ok.store(true, Relaxed);
                    target.ever_ok.store(true, Relaxed);
                    ticker.reset();
                }
                _ => {
                    target.ok.store(false, Relaxed);
                }
            }
        }
    }
}
