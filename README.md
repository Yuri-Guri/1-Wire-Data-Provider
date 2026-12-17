# 1-Wire-Data-Provider on NanoPi Duo2
An asynchronous industrial gateway written in Rust for polling 1-Wire temperature sensors DS18B20 via a DS2480B  hardware bus master
# 1-Wire DS2480B Data Provider (`nanopi-1wire-gw`) (v26.11.6 for NanoPi Duo2 Armbian Linux 6.6.75-legacy-sunxi)

An asynchronous industrial gateway written in Rust for polling 1-Wire temperature sensors (DS18B20) via a **DS2480B** hardware bus master (*Flexible Speed* mode), publishing telemetry to **InfluxDB 1.8.10, MQTT**, serving registers over **Modbus TCP**, and providing an embedded Web UI with Server-Sent Events (SSE) and a live configuration editor.

<img width="1392" height="708" alt="ds2480_data_orovider_1" src="https://github.com/user-attachments/assets/117c05c3-22f3-459d-911c-09f21a4d2c68" />

 **Features**

- **DS2480B Driver (Flexible Speed):**
  - Adapter initialization, hardware ROM search acceleration (`Search Accelerator 0xB1` / `0xA1`), and CRC8 checksum verification for both ROM addresses and Scratchpad data.
  - Filtering of DS18B20 power-on reset values (`0x0550` / `85.0 °C`).
  - Expected sensor tracking against `[sensor_names]`: deduplicated missing sensor detection (`BTreeSet`) with sensor names and ROMs logged to the event stream (`missing_sensors_total`).
  - Detailed fault diagnostics: bus short circuit (`GND`), missing `Presence` pulse (empty bus), `CRC8` errors, and UART I/O timeouts (`io_errors_total`).
  - Automatic serial port reconnection and bus state tracking (`Online`, `Degraded`, `BusLost`).
- **Multi-Target InfluxDB 1.8.10 Writer:**
  - Supports both a single `[influxdb]` section and an array of targets `[[influxdb]]` (e.g., simultaneous local and remote database writes).
  - Independent ring buffer (`ring_capacity`) per database with overflow drop counters (`dropped_total`).
  - Automatic retry flush every 5 seconds when a database is unreachable (`retry_ticker`), plus immediate flush on urgent bus state transitions (`urgent`).
  - HTTP Basic Auth support and Line Protocol special character escaping for measurement names and tag values.
- **MQTT Integration:**
  - Publishes full JSON telemetry to `<topic_prefix>/status` and individual sensor temperatures to `<topic_prefix>/sensor/<name>`.
  - Subscribes to `<topic_prefix>/cmd` for remote control commands (`poll` — trigger immediate bus poll, `reset` — reset DS2480B adapter).
- **Modbus TCP Slave:**
  - Built-in Modbus TCP server supporting function codes `0x03` (Read Holding Registers) and `0x04` (Read Input Registers) with a 30-second socket I/O timeout.
  - Gateway liveness monitoring via `uptime` (registers `4..5`) and `BusState` (register `0`).
  - Deterministic sensor register mapping (`10..63`, up to 54 sensors) using natural sorting of sensor names from `[sensor_names]`.
- **Web UI & `config.toml` Editor:**
  - Single-page Web UI (embedded into the binary at compile time) with real-time updates over SSE (`/api/events`), SoC temperature/frequency and RAM usage pills in the header, and XSS-safe rendering.
  - Built-in `config.toml` editor with TOML syntax validation prior to saving, automatic `config.toml.bak` backup creation, `+ New ROMs` auto-discovery helper, and one-click service restart.
  - Live DigiTemp-compatible output with clipboard copy, name/ROM filter, and `X-Api-Key` protection for management endpoints.

---

## Project Structure

```text
nanopi-1wire-gw/
├── .cargo/
│   └── config.toml        # Cross-linker configuration for ARMv7 (armhf)
├── assets/
│   └── index.html         # Web UI and modal config editor (embedded at compile time)
├── src/
│   ├── main.rs            # Entry point, config loader, task supervisor, and graceful shutdown
│   ├── models.rs          # Config, telemetry, event, and SharedState data structures
│   ├── driver.rs          # DS2480B protocol (Flexible Speed, Search Accelerator 0xB1, CRC8, diagnostics)
│   ├── influx.rs          # InfluxDB 1.8 workers with ring buffers, retry-flush, and tag escaping
│   ├── mqtt.rs            # MQTT client (telemetry publisher and poll/reset command handler)
│   ├── modbus.rs          # Modbus TCP Slave (bus status, uptime, and sensor temperature register map)
│   └── web.rs             # Axum HTTP server, REST API, SSE stream, config editor, and X-Api-Key auth
├── Cargo.toml             # Dependencies and release profile optimizations (opt-level = "z", LTO, strip)
├── config.toml            # Runtime configuration file (UART, InfluxDB, MQTT, Modbus, Web, sensors)
└── README.md              # Project documentation
```

---

## Building

### Native Build (Current Host Architecture)

```bash
cargo build --release
```

Output binary: `target/release/nanopi-1wire-gw`.

### Cross-Compilation for ARMv7 (`armhf`, e.g., NanoPi Duo2)

1. Install the ARM cross-linker and Rust target:
  
  ```bash
  sudo apt update && sudo apt install -y gcc-arm-linux-gnueabihf
  rustup target add armv7-unknown-linux-gnueabihf
  ```
  
2. Ensure `.cargo/config.toml` specifies the linker:
  
  ```toml
  [target.armv7-unknown-linux-gnueabihf]
  linker = "arm-linux-gnueabihf-gcc"
  ```
  
3. Build the release binary:
  
  ```bash
  cargo build --release --target armv7-unknown-linux-gnueabihf
  ```
  
  Output binary: `target/armv7-unknown-linux-gnueabihf/release/nanopi-1wire-gw`.

---

## Configuration (`config.toml`)

By default, the gateway looks for `config.toml` in the same directory as the executable. You can also pass a custom path as the first CLI argument:

```bash
./nanopi-1wire-gw /opt/nanopi-1wire-gw/config.toml
```

### Complete `config.toml` Example

```toml
[onewire]
port = "/dev/ttyS1"          # Serial UART port connected to DS2480B
baud_rate = 9600             # Baud rate (9600 bps default for DS2480B)
timeout_ms = 600             # UART read/write timeout (ms)
poll_interval_ms = 10000     # Bus polling interval (ms)
max_sensors = 32             # Maximum number of sensors during ROM search
comm_lost_threshold = 3      # Consecutive failed poll cycles before BusLost state

# Local InfluxDB 1.8 instance
[[influxdb]]
name = "local"               # Target label shown in logs and Web UI
enabled = true
url = "http://127.0.0.1:8086"
database = "sensors_db"
measurement = "temperature"
username = ""
password = ""
ring_capacity = 2000         # Ring buffer capacity (in Line Protocol lines)
flush_interval_sec = 45      # Regular buffer flush interval (sec)

# Remote InfluxDB 1.8 instance (optional)
[[influxdb]]
name = "remote"
enabled = false
url = "http://192.168.1.50:8086"
database = "sensors_db"
measurement = "temperature"
username = "admin"
password = "secret"
ring_capacity = 5000
flush_interval_sec = 60

[mqtt]
enabled = true
broker_host = "127.0.0.1"
broker_port = 1883
username = ""
password = ""
client_id = "nanopi-1wire-gw"
topic_prefix = "sbc/1wire"

[modbus]
enabled = false
bind = "0.0.0.0:502"         # Ports < 1024 require root or CAP_NET_BIND_SERVICE
unit_id = 1                  # Modbus Unit ID (0 = accept requests for any Unit ID)

[web]
bind = "0.0.0.0:8124"        # HTTP server bind address and port
api_key = ""                 # API key for POST endpoints and config editor (empty = open)

[sensor_names]
"28F4764592070295" = "sensor_1"
"28CD6C3F0D000039" = "sensor_2"
"282F9A3F0D000044" = "sensor_3"
```

---

## Modbus TCP Register Map

The server supports function codes **`0x03`** (Read Holding Registers) and **`0x04`** (Read Input Registers) across 0-based addresses **`0..63`** (64 registers, 16-bit Big-Endian words):

| Register | Type | Description |
| --- | --- | --- |
| `0` | `uint16` | 1-Wire bus state (`BusState`): `0` = `Online`, `1` = `Degraded`, `2` = `BusLost` |
| `1` | `uint16` | Number of sensors successfully read in the last cycle |
| `2` | `uint16` | Number of missing sensors in the last cycle |
| `3` | `uint16` | Cumulative CRC8 error counter (saturates at `65535`) |
| `4` | `uint16` | Gateway **uptime** in seconds, high 16 bits (`uint32` Big-Endian high word) |
| `5` | `uint16` | Gateway **uptime** in seconds, low 16 bits (`uint32` Big-Endian low word) |
| `6..9` | `uint16` | Reserved (`0`) |
| `10..63` | `int16` | Sensor temperatures (up to 54 sensors) scaled by `100` (e.g., `2350` = `23.50 °C`). Value `0x8000` (`-32768`) indicates sensor offline or no data |

> **Sensor ordering in registers `10..63`:** Sensors defined in `[sensor_names]` are sorted by their human-readable names using natural sort order (`sensor_1`, `sensor_2`, ..., `sensor_10`), breaking ties by ROM address.

---

## HTTP API & MQTT

### Public GET Endpoints

- `GET /` — Embedded Web UI.
- `GET /api/status` — Latest telemetry snapshot, data age (`age_ms`), dynamic `stale` flag, and active InfluxDB buffer usage.
- `GET /api/health` — Gateway uptime (`uptime_sec`), bus statistics (`polls_ok`, `crc_errors_total`, `missing_sensors_total`, `io_errors_total`, `port_reconnects`, `bus_lost_events`, `last_latency_ms`), storage states (`influx_targets`, `mqtt_ok`, `modbus_ok`), and host system metrics (`system`: `cpu_temp_c`, `cpu_freq_mhz`, `proc_rss_mb`, `mem_used_mb`, `mem_total_mb`).
- `GET /api/events` — Real-time Server-Sent Events (SSE) stream: `Telemetry`, `Alert`, and `Lagged`.

### Protected Endpoints (`X-Api-Key`)

When `web.api_key` is set in `config.toml`, requests must include the `X-Api-Key: <your_key>` header:

- `GET /api/config` — Read current `config.toml` contents and check if `.bak` exists.
- `POST /api/config` — Validate TOML syntax, create `config.toml.bak`, write new config, and optionally restart (`restart: true`).
- `POST /api/config/restore` — Load `config.toml.bak` into the editor.
- `POST /api/cmd/poll` — Trigger an immediate out-of-schedule bus poll (resets poll interval timer).
- `POST /api/cmd/reset_bus` — Force close serial port and re-initialize DS2480B.
- `POST /api/cmd/restart` — Restart the gateway process (`exit(0)`, requires `Restart=always` in `systemd`).
- `POST /api/storage/flush` — Immediately flush buffered data to all enabled InfluxDB targets.
- `POST /api/health/reset` — Reset diagnostic error and poll counters.

### MQTT Topics

- `<topic_prefix>/status` *(pub)* — JSON-serialized `BusTelemetry` object.
- `<topic_prefix>/sensor/<name>` *(pub)* — Sensor temperature in °C (`%.2f` format).
- `<topic_prefix>/cmd` *(sub)* — Plain-text commands: `poll` or `reset`.

---

## InfluxDB Line Protocol Format

Each poll cycle generates the following measurements:

1. **Bus status:**
  
  ```text
  onewire_bus_status bus_lost=0i,sensors_found=3i,crc_errors=0i,missing_sensors=0i <timestamp_ns>
  ```
  
2. **Sensor readings** (measurement name configured via `measurement`, defaults to `temperature`):
  
  ```text
  temperature,rom=28F4764592070295,name=sensor_1 temp=23.50 <timestamp_ns>
  ```
  

---

## Running with systemd

Example unit file `/etc/systemd/system/nanopi-1wire-gw.service`:

```ini
[Unit]
Description=1-Wire DS2480B Gateway
# Wait for full network initialization, not just the network stack startup
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=30
StartLimitBurst=5

[Service]
Type=simple
User=armbian
Group=dialout
WorkingDirectory=/opt/nanopi-1wire-gw
ExecStart=/opt/nanopi-1wire-gw/nanopi-1wire-gw

# Allow binding to port 502 directly via systemd (persists across binary updates)
AmbientCapabilities=CAP_NET_BIND_SERVICE
CapabilityBoundingSet=CAP_NET_BIND_SERVICE

# Limit log level to avoid filling up zram on NanoPi
Environment="RUST_LOG=warn"
# Increase scheduler priority for stable UART and Modbus timings
Nice=-5

# Protection against infinite restart loops (max 5 attempts within 30 seconds)
Restart=always
RestartSec=3

# Strict filesystem isolation: read-only everywhere except the working directory
ProtectSystem=strict
ReadWritePaths=/opt/nanopi-1wire-gw
ProtectHome=true
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
```

> **Important:** `Restart=always` is required so the **Save & Restart** button in the Web UI configuration editor automatically restarts the service after it exits with code `0`.

Enable and start the service:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now nanopi-1wire-gw
sudo journalctl -u nanopi-1wire-gw -f
```
