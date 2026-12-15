mod driver; mod influx; mod modbus; mod models; mod mqtt; mod web;
use anyhow::Context;
use models::{AppConfig, BusEvent, InfluxTargetState, SharedState};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, mpsc, oneshot, RwLock};
use tokio::task::JoinSet;

fn resolve_config_path() -> anyhow::Result<PathBuf> {
    if let Some(p) = std::env::args().nth(1) {
        return Ok(PathBuf::from(p));
    }
    let exe = std::env::current_exe().context("Failed to determine executable path")?;
    let dir = exe.parent().ok_or_else(|| anyhow::anyhow!("Executable {} has no parent directory", exe.display()))?;
    Ok(dir.join("config.toml"))
}

fn format_task_exit(name: &str, res: Result<(), tokio::task::JoinError>) -> String {
    match res {
        Ok(()) => format!("Background task '{name}' exited unexpectedly"),
        Err(e) if e.is_panic() => format!("CRITICAL FAILURE: panic in task '{name}': {e}"),
        Err(e) => format!("Task '{name}' cancelled: {e}"),
    }
}

fn detect_host_tz_offset_min() -> i32 {
    if let Ok(out) = std::process::Command::new("date").arg("+%z").output() {
        let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if s.len() == 5 {
            let sign = if s.starts_with('-') { -1 } else { 1 };
            if let (Ok(hh), Ok(mm)) = (s[1..3].parse::<i32>(), s[3..5].parse::<i32>()) {
                return sign * (hh * 60 + mm);
            }
        }
    }
    0
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cfg_path = resolve_config_path()?;
    let raw_cfg = std::fs::read_to_string(&cfg_path)
        .with_context(|| format!("Failed to read config file: {}", cfg_path.display()))?;
    let cfg: AppConfig = toml::from_str(&raw_cfg)
        .with_context(|| format!("TOML syntax error in config file: {}", cfg_path.display()))?;

    let (cmd_tx, cmd_rx) = mpsc::channel(32);
    let (events_tx, _) = broadcast::channel(128);
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<String>();
    let now_sec = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();

    let influx_targets = cfg.influxdb.iter().enumerate().map(|(i, c)| {
        let name = if c.name == "default" && cfg.influxdb.len() > 1 {
            format!("db_{}", i + 1)
        } else {
            c.name.clone()
        };
        InfluxTargetState {
            name,
            enabled: c.enabled,
            ring_used: AtomicUsize::new(0),
            ring_cap: c.ring_capacity,
            dropped_total: AtomicU64::new(0),
            ok: AtomicBool::new(false),
            ever_ok: AtomicBool::new(false),
        }
    }).collect();

    let state = Arc::new(SharedState {
        latest: RwLock::new(None), last_update_ms: AtomicU64::new(0), polls_ok: AtomicU64::new(0),
        crc_errors_total: AtomicU64::new(0), missing_sensors_total: AtomicU64::new(0),
        io_errors_total: AtomicU64::new(0), port_reconnects: AtomicU64::new(0),
        bus_lost_events: AtomicU64::new(0), last_latency_ms: AtomicU64::new(0),
        influx_targets, mqtt_enabled: cfg.mqtt.enabled,
        mqtt_ok: AtomicBool::new(false), mqtt_ever_ok: AtomicBool::new(false),
        modbus_enabled: cfg.modbus.enabled, modbus_ok: AtomicBool::new(false),
        modbus_bind: cfg.modbus.bind.clone(),
        started_at_sec: now_sec, tz_offset_min: detect_host_tz_offset_min(), cmd_tx, events_tx: events_tx.clone(),
        port_name: cfg.onewire.port.clone(), poll_interval_ms: cfg.onewire.poll_interval_ms,
        config_path: cfg_path.clone(),
    });

    let mut driver_handle = tokio::spawn(driver::run_driver(cfg.onewire.clone(), cfg.sensor_names.clone(), state.clone(), cmd_rx));

    let mut influx_set: JoinSet<(usize, String)> = JoinSet::new();
    for (idx, inf_cfg) in cfg.influxdb.iter().cloned().enumerate() {
        if !inf_cfg.enabled {
            continue;
        }
        let t_name = state.influx_targets[idx].name.clone();
        let st = state.clone();
        let rx = events_tx.subscribe();
        influx_set.spawn(async move {
            influx::run_influx(inf_cfg, idx, st, rx).await;
            (idx, t_name)
        });
    }

    let mut mqtt_handle = if cfg.mqtt.enabled {
        Some(tokio::spawn(mqtt::run_mqtt(cfg.mqtt.clone(), state.clone(), events_tx.subscribe())))
    } else {
        None
    };

    if cfg.modbus.enabled {
        tokio::spawn(modbus::run_modbus(cfg.modbus.clone(), cfg.sensor_names.clone(), state.clone()));
    }

    let state_mon = state.clone();
    let mut shutdown_tx_opt = Some(shutdown_tx);

    tokio::spawn(async move {
        loop {
            tokio::select! {
                res = &mut driver_handle => {
                    let msg = format_task_exit("driver", res);
                    eprintln!("{msg}");
                    let _ = state_mon.events_tx.send(BusEvent::Alert { level: "CRIT".into(), message: msg.clone() });
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    if let Some(tx) = shutdown_tx_opt.take() {
                        let _ = tx.send(msg);
                    }
                    break;
                }
                Some(res) = influx_set.join_next(), if !influx_set.is_empty() => {
                    match res {
                        Ok((idx, name)) => {
                            state_mon.influx_targets[idx].ok.store(false, Relaxed);
                            let msg = format!("Background task 'influx[{name}]' exited unexpectedly");
                            eprintln!("{msg}");
                            let _ = state_mon.events_tx.send(BusEvent::Alert { level: "CRIT".into(), message: msg });
                        }
                        Err(e) => {
                            let msg = format!("CRITICAL FAILURE: panic in task 'influx': {e}");
                            eprintln!("{msg}");
                            let _ = state_mon.events_tx.send(BusEvent::Alert { level: "CRIT".into(), message: msg });
                        }
                    }
                }
                res = async { mqtt_handle.as_mut().unwrap().await }, if mqtt_handle.is_some() => {
                    mqtt_handle = None;
                    state_mon.mqtt_ok.store(false, Relaxed);
                    let msg = format_task_exit("mqtt", res);
                    eprintln!("{msg}");
                    let _ = state_mon.events_tx.send(BusEvent::Alert { level: "CRIT".into(), message: msg });
                }
            }
        }
    });

    if cfg.sensor_names.len() > cfg.onewire.max_sensors {
        eprintln!(
            "WARNING: [sensor_names] defines {} sensors, but onewire.max_sensors = {}. Extra sensors will not be polled and will appear as missing!",
            cfg.sensor_names.len(),
            cfg.onewire.max_sensors
        );
    }

    if cfg.web.api_key.trim().is_empty() {
        eprintln!("WARNING: web.api_key is empty — management API endpoints (/api/cmd/*, /api/health/reset, /api/storage/flush, /api/config) are unprotected!");
    }

    let app = web::router(state, cfg.web.api_key);
    let listener = tokio::net::TcpListener::bind(&cfg.web.bind).await?;
    println!("1-Wire Gateway started on http://{}", cfg.web.bind);

    let (err_tx, mut err_rx) = oneshot::channel::<String>();
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            if let Ok(reason) = shutdown_rx.await {
                let _ = err_tx.send(reason);
            }
        })
        .await?;

    if let Ok(reason) = err_rx.try_recv() {
        anyhow::bail!(reason);
    }
    Ok(())
}
