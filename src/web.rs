use crate::models::{AppConfig, BusCmd, BusEvent, BusState, SharedState};
use axum::{
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{sse::{Event, KeepAlive, Sse}, Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use futures_util::stream::Stream;
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio_stream::{wrappers::{errors::BroadcastStreamRecvError, BroadcastStream}, StreamExt};

const INDEX_HTML: &str = include_str!("../assets/index.html");

#[derive(Serialize)]
struct ApiMessage { ok: bool, message: String }

#[derive(Deserialize)]
struct ConfigSaveReq {
    content: String,
    #[serde(default)]
    restart: bool,
}

pub fn router(state: Arc<SharedState>, api_key: String) -> Router {
    let protected = Router::new()
        .route("/api/health/reset", post(reset_health))
        .route("/api/cmd/poll", post(cmd_poll))
        .route("/api/cmd/reset_bus", post(cmd_reset_bus))
        .route("/api/cmd/restart", post(cmd_restart))
        .route("/api/storage/flush", post(cmd_flush))
        .route("/api/config", get(get_config).post(save_config))
        .route("/api/config/restore", post(restore_config))
        .route_layer(middleware::from_fn_with_state(api_key, auth_guard));

    Router::new()
        .route("/", get(|| async { Html(INDEX_HTML) }))
        .route("/api/events", get(sse_events))
        .route("/api/status", get(get_status))
        .route("/api/health", get(get_health))
        .merge(protected)
        .with_state(state)
}

async fn auth_guard(State(key): State<String>, headers: HeaderMap, req: Request, next: Next) -> Response {
    if !key.is_empty() && headers.get("x-api-key").and_then(|v| v.to_str().ok()) != Some(key.as_str()) {
        return (StatusCode::UNAUTHORIZED, Json(ApiMessage { ok: false, message: "Invalid X-Api-Key".into() })).into_response();
    }
    next.run(req).await
}

async fn sse_events(State(state): State<Arc<SharedState>>) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let stream = BroadcastStream::new(state.events_tx.subscribe()).filter_map(|msg| match msg {
        Ok(BusEvent::Alert { ref message, .. }) if message == "FLUSH_NOW" => None,
        Ok(ev) => serde_json::to_string(&ev).ok().map(|j| Ok(Event::default().data(j))),
        Err(BroadcastStreamRecvError::Lagged(skipped)) => {
            let payload = serde_json::json!({ "type": "Lagged", "data": { "skipped": skipped } }).to_string();
            Some(Ok(Event::default().data(payload)))
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(5)))
}

async fn get_status(State(state): State<Arc<SharedState>>) -> impl IntoResponse {
    let latest = state.latest.read().await.clone();
    let now_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
    let age_ms = now_ms.saturating_sub(state.last_update_ms.load(Relaxed));
    let total_used: usize = state.influx_targets.iter().filter(|t| t.enabled).map(|t| t.ring_used.load(Relaxed)).sum();
    match latest {
        Some(t) => (StatusCode::OK, Json(serde_json::json!({
            "ok": true, "stale": age_ms > state.poll_interval_ms.saturating_mul(3).max(5_000) || t.state == BusState::BusLost,
            "age_ms": age_ms, "telemetry": t, "influx_buffer_len": total_used,
        }))),
        None => (StatusCode::SERVICE_UNAVAILABLE, Json(serde_json::json!({ "ok": false, "error": "Waiting for first poll" }))),
    }
}

fn read_sys_metrics() -> serde_json::Value {
    let cpu_temp_c = std::fs::read_to_string("/sys/class/thermal/thermal_zone0/temp")
        .ok()
        .and_then(|s| s.trim().parse::<f64>().ok())
        .map(|v| if v > 1000.0 { v / 1000.0 } else { v });

    let cpu_freq_mhz = std::fs::read_to_string("/sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq")
        .or_else(|_| std::fs::read_to_string("/sys/devices/system/cpu/cpu0/cpufreq/cpuinfo_cur_freq"))
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|khz| khz / 1000);

    let proc_rss_mb = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse::<f64>().ok())
                .map(|kb| (kb / 1024.0 * 10.0).round() / 10.0)
        });

    let (mem_used_mb, mem_total_mb) = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .map(|s| {
            let mut total_kb = None;
            let mut avail_kb = None;
            for line in s.lines() {
                if line.starts_with("MemTotal:") {
                    total_kb = line.split_whitespace().nth(1).and_then(|v| v.parse::<u64>().ok());
                } else if line.starts_with("MemAvailable:") {
                    avail_kb = line.split_whitespace().nth(1).and_then(|v| v.parse::<u64>().ok());
                }
            }
            match (total_kb, avail_kb) {
                (Some(tot), Some(avail)) => {
                    let used = tot.saturating_sub(avail);
                    (Some((used + 512) / 1024), Some((tot + 512) / 1024))
                }
                _ => (None, None),
            }
        })
        .unwrap_or((None, None));

    let hostname = std::fs::read_to_string("/proc/sys/kernel/hostname")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let (load_1m, load_5m, load_15m) = std::fs::read_to_string("/proc/loadavg")
        .ok()
        .map(|s| {
            let mut it = s.split_whitespace();
            let l1 = it.next().and_then(|v| v.parse::<f64>().ok());
            let l5 = it.next().and_then(|v| v.parse::<f64>().ok());
            let l15 = it.next().and_then(|v| v.parse::<f64>().ok());
            (l1, l5, l15)
        })
        .unwrap_or((None, None, None));

    serde_json::json!({
        "hostname": hostname,
        "cpu_temp_c": cpu_temp_c.map(|t| (t * 10.0).round() / 10.0),
        "cpu_freq_mhz": cpu_freq_mhz,
        "load_1m": load_1m,
        "load_5m": load_5m,
        "load_15m": load_15m,
        "proc_rss_mb": proc_rss_mb,
        "mem_used_mb": mem_used_mb,
        "mem_total_mb": mem_total_mb,
    })
}

async fn get_health(State(state): State<Arc<SharedState>>) -> impl IntoResponse {
    let now_sec = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let now_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
    let last_ms = state.last_update_ms.load(Relaxed);

    let targets_json: Vec<_> = state.influx_targets.iter().map(|t| serde_json::json!({
        "name": t.name,
        "enabled": t.enabled,
        "ok": t.ok.load(Relaxed),
        "ever_ok": t.ever_ok.load(Relaxed),
        "ring_used": t.ring_used.load(Relaxed),
        "ring_cap": t.ring_cap,
        "dropped_total": t.dropped_total.load(Relaxed),
    })).collect();

    let total_used: usize = state.influx_targets.iter().filter(|t| t.enabled).map(|t| t.ring_used.load(Relaxed)).sum();
    let total_cap: usize = state.influx_targets.iter().filter(|t| t.enabled).map(|t| t.ring_cap).sum();
    let total_dropped: u64 = state.influx_targets.iter().map(|t| t.dropped_total.load(Relaxed)).sum();

    Json(serde_json::json!({
        "status": "ok",
        "server_time_ms": now_ms,
        "tz_offset_min": state.tz_offset_min,
        "uptime_sec": now_sec.saturating_sub(state.started_at_sec),
        "onewire": {
            "port": state.port_name, "mode": "DS2480B Flexible Speed",
            "polls_ok": state.polls_ok.load(Relaxed), "crc_errors_total": state.crc_errors_total.load(Relaxed),
            "missing_sensors_total": state.missing_sensors_total.load(Relaxed),
            "io_errors_total": state.io_errors_total.load(Relaxed),
            "port_reconnects": state.port_reconnects.load(Relaxed), "bus_lost_events": state.bus_lost_events.load(Relaxed),
            "last_latency_ms": state.last_latency_ms.load(Relaxed),
            "last_frame_age_ms": if last_ms > 0 { Some(now_ms.saturating_sub(last_ms)) } else { None },
        },
        "storage": {
            "influx_targets": targets_json,
            "influx_ring_used": total_used,
            "influx_ring_cap": total_cap,
            "influx_dropped_total": total_dropped,
            "mqtt_enabled": state.mqtt_enabled,
            "mqtt_ok": state.mqtt_ok.load(Relaxed),
            "mqtt_ever_ok": state.mqtt_ever_ok.load(Relaxed),
            "modbus_enabled": state.modbus_enabled,
            "modbus_ok": state.modbus_ok.load(Relaxed),
            "modbus_bind": state.modbus_bind,
        },
        "system": read_sys_metrics(),
    }))
}

async fn get_config(State(state): State<Arc<SharedState>>) -> impl IntoResponse {
    let bak_path = state.config_path.with_extension("toml.bak");
    match std::fs::read_to_string(&state.config_path) {
        Ok(content) => (StatusCode::OK, Json(serde_json::json!({
            "ok": true,
            "path": state.config_path.display().to_string(),
            "has_bak": bak_path.exists(),
            "content": content,
        }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({
            "ok": false,
            "message": format!("Failed to read file: {e}"),
        }))),
    }
}

async fn save_config(State(state): State<Arc<SharedState>>, Json(req): Json<ConfigSaveReq>) -> impl IntoResponse {
    if let Err(e) = toml::from_str::<AppConfig>(&req.content) {
        return (StatusCode::BAD_REQUEST, Json(ApiMessage {
            ok: false,
            message: format!("TOML syntax error: {e}"),
        }));
    }

    if let Ok(old) = std::fs::read_to_string(&state.config_path) {
        let bak_path = state.config_path.with_extension("toml.bak");
        let _ = std::fs::write(&bak_path, old);
    }

    if let Err(e) = std::fs::write(&state.config_path, &req.content) {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiMessage {
            ok: false,
            message: format!("Failed to write file: {e}"),
        }));
    }

    if req.restart {
        let _ = state.events_tx.send(BusEvent::Alert {
            level: "WARN".into(),
            message: "Configuration saved. Restarting gateway...".into(),
        });
        tokio::spawn(async {
            tokio::time::sleep(Duration::from_millis(350)).await;
            std::process::exit(0);
        });
        return (StatusCode::OK, Json(ApiMessage {
            ok: true,
            message: "Saved. Gateway is restarting...".into(),
        }));
    }

    let _ = state.events_tx.send(BusEvent::Alert {
        level: "INFO".into(),
        message: "File config.toml saved (no restart)".into(),
    });
    (StatusCode::OK, Json(ApiMessage {
        ok: true,
        message: "Configuration saved (no restart)".into(),
    }))
}

async fn restore_config(State(state): State<Arc<SharedState>>) -> impl IntoResponse {
    let bak_path = state.config_path.with_extension("toml.bak");
    match std::fs::read_to_string(&bak_path) {
        Ok(content) => (StatusCode::OK, Json(serde_json::json!({
            "ok": true,
            "content": content,
            "message": "Backup loaded into editor (click Save to apply)",
        }))),
        Err(e) => (StatusCode::NOT_FOUND, Json(serde_json::json!({
            "ok": false,
            "message": format!("Failed to read .bak file: {e}"),
        }))),
    }
}

async fn reset_health(State(state): State<Arc<SharedState>>) -> impl IntoResponse {
    state.reset_counters();
    let _ = state.events_tx.send(BusEvent::Alert { level: "INFO".into(), message: "Diagnostic counters reset".into() });
    (StatusCode::OK, Json(ApiMessage { ok: true, message: "Diagnostic counters reset".into() }))
}

async fn cmd_poll(State(state): State<Arc<SharedState>>) -> impl IntoResponse {
    let _ = state.cmd_tx.send(BusCmd::PollNow).await;
    (StatusCode::ACCEPTED, Json(ApiMessage { ok: true, message: "Out-of-schedule poll triggered".into() }))
}

async fn cmd_reset_bus(State(state): State<Arc<SharedState>>) -> impl IntoResponse {
    let _ = state.cmd_tx.send(BusCmd::ResetAdapter).await;
    (StatusCode::ACCEPTED, Json(ApiMessage { ok: true, message: "DS2480B adapter reset triggered".into() }))
}

async fn cmd_restart(State(state): State<Arc<SharedState>>) -> impl IntoResponse {
    let _ = state.events_tx.send(BusEvent::Alert {
        level: "WARN".into(),
        message: "Gateway restart triggered via Web UI...".into(),
    });
    tokio::spawn(async {
        tokio::time::sleep(Duration::from_millis(350)).await;
        std::process::exit(0);
    });
    (StatusCode::ACCEPTED, Json(ApiMessage { ok: true, message: "Gateway is restarting...".into() }))
}

async fn cmd_flush(State(state): State<Arc<SharedState>>) -> impl IntoResponse {
    let _ = state.events_tx.send(BusEvent::Alert { level: "INFO".into(), message: "FLUSH_NOW".into() });
    (StatusCode::ACCEPTED, Json(ApiMessage { ok: true, message: "InfluxDB buffer flush triggered".into() }))
}
