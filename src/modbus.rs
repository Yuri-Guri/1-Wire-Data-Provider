use crate::models::{BusEvent, BusState, ModbusConfig, SharedState};
use std::collections::HashMap;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const MODBUS_IO_TIMEOUT: Duration = Duration::from_secs(30);

fn natural_key(s: &str) -> (String, u64) {
    let trimmed = s.trim();
    let num_start = trimmed.rfind(|c: char| !c.is_ascii_digit()).map(|i| i + 1).unwrap_or(0);
    if num_start < trimmed.len() {
        if let Ok(n) = trimmed[num_start..].parse::<u64>() {
            return (trimmed[..num_start].to_ascii_lowercase(), n);
        }
    }
    (trimmed.to_ascii_lowercase(), 0)
}

async fn build_registers(state: &SharedState, ordered_sensors: &[(String, String)]) -> [u16; 64] {
    let mut regs = [0u16; 64];
    let latest = state.latest.read().await.clone();

    let (bus_code, found_cnt, miss_cnt) = match &latest {
        Some(t) => {
            let st = match t.state {
                BusState::Online => 0,
                BusState::Degraded => 1,
                BusState::BusLost => 2,
            };
            (st, t.total_found as u16, t.missing_sensors_in_cycle as u16)
        }
        None => (2, 0, state.missing_sensors_total.load(Relaxed) as u16),
    };

    regs[0] = bus_code;
    regs[1] = found_cnt;
    regs[2] = miss_cnt;
    regs[3] = (state.crc_errors_total.load(Relaxed).min(u16::MAX as u64)) as u16;

    let now_sec = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    let uptime = (now_sec.saturating_sub(state.started_at_sec)).min(u32::MAX as u64) as u32;
    regs[4] = (uptime >> 16) as u16;
    regs[5] = (uptime & 0xFFFF) as u16;

    for i in 10..64 {
        regs[i] = 0x8000u16;
    }

    if let Some(t) = latest {
        let by_rom: HashMap<String, f32> = t
            .sensors
            .into_iter()
            .filter(|s| s.crc_ok)
            .map(|s| (s.rom.to_ascii_uppercase(), s.temp_c))
            .collect();

        for (idx, (rom, _name)) in ordered_sensors.iter().enumerate() {
            if let Some(&temp_c) = by_rom.get(rom) {
                let scaled = (temp_c * 100.0).round().clamp(-32767.0, 32767.0) as i16;
                regs[10 + idx] = scaled as u16;
            }
        }
    }

    regs
}

fn make_exception(tx_id: u16, unit_id: u8, func: u8, code: u8) -> Vec<u8> {
    vec![
        (tx_id >> 8) as u8,
        (tx_id & 0xFF) as u8,
        0x00,
        0x00,
        0x00,
        0x03,
        unit_id,
        func | 0x80,
        code,
    ]
}

async fn handle_client(
    mut stream: TcpStream,
    expected_unit: u8,
    state: Arc<SharedState>,
    ordered_sensors: Arc<Vec<(String, String)>>,
) {
    let mut mbap = [0u8; 7];
    loop {
        match timeout(MODBUS_IO_TIMEOUT, stream.read_exact(&mut mbap)).await {
            Ok(Ok(_)) => {}
            _ => break,
        }
        let tx_id = u16::from_be_bytes([mbap[0], mbap[1]]);
        let proto_id = u16::from_be_bytes([mbap[2], mbap[3]]);
        let len = u16::from_be_bytes([mbap[4], mbap[5]]) as usize;
        let unit_id = mbap[6];

        if proto_id != 0 || !(2..=256).contains(&len) {
            break;
        }
        let mut pdu = vec![0u8; len - 1];
        match timeout(MODBUS_IO_TIMEOUT, stream.read_exact(&mut pdu)).await {
            Ok(Ok(_)) => {}
            _ => break,
        }

        if expected_unit != 0 && unit_id != expected_unit && unit_id != 255 {
            continue;
        }

        let func = pdu[0];
        let resp = match func {
            0x03 | 0x04 => {
                if pdu.len() < 5 {
                    make_exception(tx_id, unit_id, func, 0x03)
                } else {
                    let start = u16::from_be_bytes([pdu[1], pdu[2]]) as usize;
                    let count = u16::from_be_bytes([pdu[3], pdu[4]]) as usize;
                    let regs = build_registers(&state, &ordered_sensors).await;
                    if count == 0 || count > 125 || start + count > regs.len() {
                        make_exception(tx_id, unit_id, func, 0x02)
                    } else {
                        let byte_count = (count * 2) as u8;
                        let total_len = (3 + count * 2) as u16;
                        let mut out = Vec::with_capacity(6 + total_len as usize);
                        out.extend_from_slice(&tx_id.to_be_bytes());
                        out.extend_from_slice(&0u16.to_be_bytes());
                        out.extend_from_slice(&total_len.to_be_bytes());
                        out.push(unit_id);
                        out.push(func);
                        out.push(byte_count);
                        for &val in &regs[start..start + count] {
                            out.extend_from_slice(&val.to_be_bytes());
                        }
                        out
                    }
                }
            }
            _ => make_exception(tx_id, unit_id, func, 0x01),
        };

        match timeout(MODBUS_IO_TIMEOUT, stream.write_all(&resp)).await {
            Ok(Ok(_)) => {}
            _ => break,
        }
    }
}

pub async fn run_modbus(
    cfg: ModbusConfig,
    sensor_names: HashMap<String, String>,
    state: Arc<SharedState>,
) {
    if !cfg.enabled {
        state.modbus_ok.store(false, Relaxed);
        return;
    }

    let mut sensors: Vec<(String, String)> = sensor_names
        .into_iter()
        .map(|(rom, name)| (rom.trim().to_ascii_uppercase(), name))
        .collect();
    sensors.sort_by(|a, b| natural_key(&a.1).cmp(&natural_key(&b.1)).then_with(|| a.0.cmp(&b.0)));
    if sensors.len() > 54 {
        eprintln!(
            "WARNING Modbus TCP: [sensor_names] defines {} sensors, but register map (10..63) holds max 54. Extra sensors will be ignored.",
            sensors.len()
        );
        sensors.truncate(54);
    }
    let ordered_sensors = Arc::new(sensors);

    let listener = match TcpListener::bind(&cfg.bind).await {
        Ok(l) => {
            state.modbus_ok.store(true, Relaxed);
            println!("Modbus TCP Slave started on {} (Unit ID: {})", cfg.bind, cfg.unit_id);
            l
        }
        Err(e) => {
            state.modbus_ok.store(false, Relaxed);
            let msg = format!("Failed to start Modbus TCP on {}: {e}", cfg.bind);
            eprintln!("{msg}");
            let _ = state.events_tx.send(BusEvent::Alert { level: "CRIT".into(), message: msg });
            return;
        }
    };

    loop {
        if let Ok((stream, _addr)) = listener.accept().await {
            let _ = stream.set_nodelay(true);
            let st = state.clone();
            let ord = ordered_sensors.clone();
            let uid = cfg.unit_id;
            tokio::spawn(async move {
                handle_client(stream, uid, st, ord).await;
            });
        }
    }
}
