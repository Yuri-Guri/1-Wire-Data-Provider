use serde::{Deserialize, Deserializer, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use tokio::sync::{broadcast, mpsc, RwLock};

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    pub onewire: OneWireConfig,
    #[serde(default, deserialize_with = "deserialize_influx_list")]
    pub influxdb: Vec<InfluxConfig>,
    pub mqtt: MqttConfig,
    #[serde(default)]
    pub modbus: ModbusConfig,
    pub web: WebConfig,
    #[serde(default)]
    pub sensor_names: HashMap<String, String>,
}

fn deserialize_influx_list<'de, D>(deserializer: D) -> Result<Vec<InfluxConfig>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OneOrMany {
        One(InfluxConfig),
        Many(Vec<InfluxConfig>),
    }
    match Option::<OneOrMany>::deserialize(deserializer)? {
        Some(OneOrMany::One(item)) => Ok(vec![item]),
        Some(OneOrMany::Many(items)) => Ok(items),
        None => Ok(Vec::new()),
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct OneWireConfig {
    pub port: String,
    pub baud_rate: u32,
    pub timeout_ms: u64,
    pub poll_interval_ms: u64,
    pub max_sensors: usize,
    pub comm_lost_threshold: u8,
}

fn default_measurement() -> String { "temperature".to_string() }
fn default_influx_name() -> String { "default".to_string() }

#[derive(Debug, Clone, Deserialize)]
pub struct InfluxConfig {
    #[serde(default = "default_influx_name")]
    pub name: String,
    pub enabled: bool,
    pub url: String,
    pub database: String,
    #[serde(default = "default_measurement")]
    pub measurement: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    pub ring_capacity: usize,
    pub flush_interval_sec: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MqttConfig {
    pub enabled: bool,
    pub broker_host: String,
    pub broker_port: u16,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    pub client_id: String,
    pub topic_prefix: String,
}

fn default_modbus_bind() -> String { "0.0.0.0:502".to_string() }
fn default_modbus_unit() -> u8 { 1 }

#[derive(Debug, Clone, Deserialize)]
pub struct ModbusConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_modbus_bind")]
    pub bind: String,
    #[serde(default = "default_modbus_unit")]
    pub unit_id: u8,
}

impl Default for ModbusConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: default_modbus_bind(),
            unit_id: default_modbus_unit(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct WebConfig {
    pub bind: String,
    #[serde(default)]
    pub api_key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum BusState { Online, Degraded, BusLost }

#[derive(Debug, Clone, Serialize)]
pub struct SensorReading {
    pub rom: String,
    pub name: String,
    pub temp_c: f32,
    pub crc_ok: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct BusTelemetry {
    pub state: BusState,
    pub sensors: Vec<SensorReading>,
    pub total_found: usize,
    pub crc_errors_in_cycle: usize,
    pub missing_sensors_in_cycle: usize,
    pub timestamp_ns: u128,
    pub urgent: bool,
}

#[derive(Debug, Clone)]
pub enum BusCmd { PollNow, ResetAdapter }

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", content = "data")]
pub enum BusEvent {
    Telemetry(BusTelemetry),
    Alert { level: String, message: String },
}

pub struct InfluxTargetState {
    pub name: String,
    pub enabled: bool,
    pub ring_used: AtomicUsize,
    pub ring_cap: usize,
    pub dropped_total: AtomicU64,
    pub ok: AtomicBool,
    pub ever_ok: AtomicBool,
}

pub struct SharedState {
    pub latest: RwLock<Option<BusTelemetry>>,
    pub last_update_ms: AtomicU64,
    pub polls_ok: AtomicU64,
    pub crc_errors_total: AtomicU64,
    pub missing_sensors_total: AtomicU64,
    pub io_errors_total: AtomicU64,
    pub port_reconnects: AtomicU64,
    pub bus_lost_events: AtomicU64,
    pub last_latency_ms: AtomicU64,
    pub influx_targets: Vec<InfluxTargetState>,
    pub mqtt_enabled: bool,
    pub mqtt_ok: AtomicBool,
    pub mqtt_ever_ok: AtomicBool,
    pub modbus_enabled: bool,
    pub modbus_ok: AtomicBool,
    pub modbus_bind: String,
    pub started_at_sec: u64,
    pub tz_offset_min: i32,
    pub cmd_tx: mpsc::Sender<BusCmd>,
    pub events_tx: broadcast::Sender<BusEvent>,
    pub port_name: String,
    pub poll_interval_ms: u64,
    pub config_path: PathBuf,
}

impl SharedState {
    pub fn reset_counters(&self) {
        self.polls_ok.store(0, Relaxed);
        self.crc_errors_total.store(0, Relaxed);
        self.missing_sensors_total.store(0, Relaxed);
        self.io_errors_total.store(0, Relaxed);
        self.port_reconnects.store(0, Relaxed);
        self.bus_lost_events.store(0, Relaxed);
        for t in &self.influx_targets {
            t.dropped_total.store(0, Relaxed);
        }
    }
}
