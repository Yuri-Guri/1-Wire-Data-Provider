use crate::models::{BusCmd, BusEvent, BusState, BusTelemetry, OneWireConfig, SensorReading, SharedState};
use serialport::{ClearBuffer, SerialPort};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::{Read, Write};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio::time::{interval, sleep, MissedTickBehavior};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResetStatus {
    Presence,
    NoPresence,
    Short,
}

fn calc_crc8(data: &[u8]) -> u8 {
    let mut crc: u8 = 0;
    for &byte in data {
        let mut inbyte = byte;
        for _ in 0..8 {
            let mix = (crc ^ inbyte) & 0x01;
            crc >>= 1;
            if mix != 0 { crc ^= 0x8C; }
            inbyte >>= 1;
        }
    }
    crc
}

fn ds2480_flex_reset(port: &mut Box<dyn SerialPort>) -> std::io::Result<ResetStatus> {
    port.write_all(&[0xE3, 0xC5])?;
    port.flush()?;
    let mut resp = [0u8; 1];
    port.read_exact(&mut resp)?;
    match resp[0] & 0x03 {
        0x00 => Ok(ResetStatus::Short),
        0x01 | 0x02 => Ok(ResetStatus::Presence),
        _ => Ok(ResetStatus::NoPresence),
    }
}

fn ds2480_tx(port: &mut Box<dyn SerialPort>, data: &[u8]) -> std::io::Result<Vec<u8>> {
    port.write_all(&[0xE1])?;
    let mut packet = Vec::with_capacity(data.len() * 2);
    for &b in data {
        packet.push(b);
        if b == 0xE3 { packet.push(0xE3); }
    }
    port.write_all(&packet)?;
    port.flush()?;
    let mut resp = vec![0u8; data.len()];
    port.read_exact(&mut resp)?;
    Ok(resp)
}

fn ds2480_search_roms(port: &mut Box<dyn SerialPort>, max_devices: usize) -> Result<Vec<[u8; 8]>, String> {
    let mut found_roms = Vec::new();
    let mut last_discrepancy: usize = 0;
    let mut last_device = false;

    while !last_device && found_roms.len() < max_devices {
        match ds2480_flex_reset(port).map_err(|e| format!("UART I/O on Reset: {e}"))? {
            ResetStatus::Short => return Err("1-Wire bus short circuit (GND)".into()),
            ResetStatus::NoPresence => {
                if found_roms.is_empty() {
                    return Ok(Vec::new());
                } else {
                    return Err("Lost Presence pulse during ROM search".into());
                }
            }
            ResetStatus::Presence => {}
        }

        ds2480_tx(port, &[0xF0]).map_err(|e| format!("UART I/O on Search cmd (0xF0): {e}"))?;

        let mut search_buf = [0u8; 16];
        let prev_rom = found_roms.last().copied().unwrap_or([0u8; 8]);

        for bit_idx in 1..=64 {
            let bit_val = if bit_idx < last_discrepancy {
                (prev_rom[(bit_idx - 1) / 8] >> ((bit_idx - 1) % 8)) & 0x01
            } else if bit_idx == last_discrepancy { 1 } else { 0 };

            if bit_val == 1 {
                let pair_idx = bit_idx - 1;
                search_buf[pair_idx / 4] |= 1 << ((pair_idx % 4) * 2 + 1);
            }
        }

        port.write_all(&[0xE3, 0xB1, 0xE1]).map_err(|e| format!("UART I/O accelerator start (0xB1): {e}"))?;
        let mut tx_escaped = Vec::with_capacity(32);
        for &b in &search_buf {
            tx_escaped.push(b);
            if b == 0xE3 { tx_escaped.push(0xE3); }
        }
        port.write_all(&tx_escaped).map_err(|e| format!("UART I/O accelerator body: {e}"))?;
        port.write_all(&[0xE3, 0xA1]).map_err(|e| format!("UART I/O accelerator stop (0xA1): {e}"))?;
        port.flush().map_err(|e| format!("UART Flush: {e}"))?;

        let mut rx_buf = [0u8; 16];
        port.read_exact(&mut rx_buf).map_err(|e| format!("Timeout reading Search ROM: {e}"))?;

        let mut rom = [0u8; 8];
        let mut last_zero: usize = 0;

        for bit_idx in 1..=64 {
            let pair_idx = bit_idx - 1;
            let pair = (rx_buf[pair_idx / 4] >> ((pair_idx % 4) * 2)) & 0x03;
            let conflict = (pair & 0x01) != 0;
            let chosen_bit = (pair >> 1) & 0x01;
            if conflict && chosen_bit == 0 { last_zero = bit_idx; }
            if chosen_bit == 1 { rom[(bit_idx - 1) / 8] |= 1 << ((bit_idx - 1) % 8); }
        }

        if rom == [0xFF; 8] {
            return Err("False Presence or open bus: sensors did not respond to search (0xFF)".into());
        }
        if calc_crc8(&rom[0..7]) != rom[7] || rom == [0u8; 8] {
            let hex: String = rom.iter().map(|b| format!("{:02X}", b)).collect();
            return Err(format!("CRC8 error during ROM search (got: {hex})"));
        }
        found_roms.push(rom);
        last_discrepancy = last_zero;
        if last_discrepancy == 0 { last_device = true; }
    }
    Ok(found_roms)
}

fn open_and_init_sync(cfg: &OneWireConfig) -> Result<Box<dyn SerialPort>, String> {
    let mut port = serialport::new(&cfg.port, cfg.baud_rate)
        .timeout(Duration::from_millis(cfg.timeout_ms))
        .open()
        .map_err(|e| format!("Failed to open port {}: {e}", cfg.port))?;
    port.write_all(&[0xC1]).map_err(|e| format!("UART I/O on DS2480B sync (0xC1): {e}"))?;
    thread::sleep(Duration::from_millis(10));
    port.clear(ClearBuffer::All).map_err(|e| format!("UART buffer clear error: {e}"))?;
    port.write_all(&[0xE3, 0x17, 0x41, 0x5D]).map_err(|e| format!("UART I/O on DS2480B config: {e}"))?;
    port.flush().map_err(|e| format!("UART Flush: {e}"))?;
    let mut cfg_resp = [0u8; 3];
    port.read_exact(&mut cfg_resp).map_err(|e| format!("DS2480B not responding to init: {e}"))?;
    Ok(port)
}

fn poll_bus_sync(
    port: &mut Box<dyn SerialPort>,
    max_sensors: usize,
    names: &HashMap<String, String>,
) -> Result<(Vec<SensorReading>, usize, Vec<String>), String> {
    let roms = ds2480_search_roms(port, max_sensors)?;

    let found_set: HashSet<String> = roms
        .iter()
        .map(|r| r.iter().map(|b| format!("{:02X}", b)).collect())
        .collect();

    let mut missing_set: BTreeSet<String> = names
        .iter()
        .filter_map(|(expected_rom, name)| {
            let norm = expected_rom.trim().to_ascii_uppercase();
            if !found_set.contains(&norm) {
                Some(format!("{} [{}]", name, norm))
            } else {
                None
            }
        })
        .collect();

    if roms.is_empty() {
        return Ok((Vec::new(), 0, missing_set.into_iter().collect()));
    }

    match ds2480_flex_reset(port).map_err(|e| format!("UART I/O before Convert T: {e}"))? {
        ResetStatus::Short => return Err("1-Wire bus short circuit before Convert T".into()),
        ResetStatus::NoPresence => return Err("No Presence pulse before Convert T".into()),
        ResetStatus::Presence => {}
    }
    ds2480_tx(port, &[0xCC, 0x44]).map_err(|e| format!("UART I/O on Convert T cmd (0x44): {e}"))?;
    thread::sleep(Duration::from_millis(750));

    let mut readings = Vec::with_capacity(roms.len());
    let mut crc_errors = 0;

    for rom in &roms {
        let rom_str: String = rom.iter().map(|b| format!("{:02X}", b)).collect();
        let name = names
            .get(&rom_str)
            .or_else(|| names.get(&rom_str.to_ascii_lowercase()))
            .cloned()
            .unwrap_or_else(|| rom_str.clone());

        match ds2480_flex_reset(port).map_err(|e| format!("UART I/O polling {name}: {e}"))? {
            ResetStatus::Short => return Err("1-Wire bus short circuit while reading sensors".into()),
            ResetStatus::NoPresence => {
                missing_set.insert(format!("{} [{}]", name, rom_str));
                continue;
            }
            ResetStatus::Presence => {}
        }
        let mut cmd = Vec::with_capacity(19);
        cmd.push(0x55);
        cmd.extend_from_slice(rom);
        cmd.push(0xBE);
        cmd.extend_from_slice(&[0xFF; 9]);

        let rx = ds2480_tx(port, &cmd).map_err(|e| format!("Timeout reading Scratchpad ({name}): {e}"))?;
        let scratchpad = &rx[10..19];
        if calc_crc8(&scratchpad[0..8]) == scratchpad[8] {
            let raw = i16::from_le_bytes([scratchpad[0], scratchpad[1]]);
            if raw != 0x0550 {
                let temp_c = raw as f32 / 16.0;
                readings.push(SensorReading { rom: rom_str, name, temp_c, crc_ok: true });
            }
        } else {
            crc_errors += 1;
        }
    }
    Ok((readings, crc_errors, missing_set.into_iter().collect()))
}

pub async fn run_driver(
    cfg: OneWireConfig,
    names: HashMap<String, String>,
    state: Arc<SharedState>,
    mut cmd_rx: mpsc::Receiver<BusCmd>,
) {
    let mut port_opt: Option<Box<dyn SerialPort>> = None;
    let mut current_state = BusState::Online;
    let mut prev_missing: Vec<String> = Vec::new();
    let mut missed_polls: u8 = 0;
    let mut ticker = interval(Duration::from_millis(cfg.poll_interval_ms));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            Some(cmd) = cmd_rx.recv() => match cmd {
                BusCmd::PollNow => {
                    ticker.reset();
                    let _ = state.events_tx.send(BusEvent::Alert { level: "INFO".into(), message: "Manual bus poll triggered".into() });
                }
                BusCmd::ResetAdapter => {
                    ticker.reset();
                    port_opt = None;
                    state.port_reconnects.fetch_add(1, Relaxed);
                    let _ = state.events_tx.send(BusEvent::Alert { level: "WARN".into(), message: "Resetting DS2480B adapter (Flexible Speed)".into() });
                }
            },
            _ = ticker.tick() => {}
        }

        let t0 = Instant::now();
        let cfg_c = cfg.clone();
        let names_c = names.clone();
        let mut port_in = port_opt.take();
        let join_res = tokio::task::spawn_blocking(move || {
            if port_in.is_none() { port_in = Some(open_and_init_sync(&cfg_c)?); }
            let port = port_in.as_mut().unwrap();
            let data = poll_bus_sync(port, cfg_c.max_sensors, &names_c)?;
            Ok::<_, String>((port_in, data))
        }).await;

        let step_res = match join_res {
            Ok(Ok(ok_data)) => Ok(ok_data),
            Ok(Err(reason)) => Err(reason),
            Err(join_err) => Err(format!("UART worker panic: {join_err}")),
        };

        match step_res {
            Ok((returned_port, (readings, crc_errs, missing_list))) => {
                port_opt = returned_port;
                missed_polls = 0;
                let missing_cnt = missing_list.len();
                state.polls_ok.fetch_add(1, Relaxed);
                state.last_latency_ms.store(t0.elapsed().as_millis() as u64, Relaxed);
                if crc_errs > 0 { state.crc_errors_total.fetch_add(crc_errs as u64, Relaxed); }
                state.missing_sensors_total.store(missing_cnt as u64, Relaxed);

                let new_state = if readings.is_empty() || crc_errs > 0 || missing_cnt > 0 {
                    BusState::Degraded
                } else {
                    BusState::Online
                };
                let state_changed = new_state != current_state;
                let missing_changed = missing_list != prev_missing;
                let urgent = state_changed || missing_changed;

                if urgent {
                    current_state = new_state;
                    prev_missing = missing_list.clone();

                    let detail = if readings.is_empty() && missing_cnt == 0 && crc_errs == 0 {
                        " (bus empty: no Presence pulse)".to_string()
                    } else if missing_cnt > 0 && crc_errs > 0 {
                        format!(" (missing: {}; CRC8 errors: {})", missing_list.join(", "), crc_errs)
                    } else if missing_cnt > 0 {
                        format!(" (missing sensors: {})", missing_list.join(", "))
                    } else if crc_errs > 0 {
                        format!(" (CRC8 errors: {})", crc_errs)
                    } else {
                        " (all sensors online)".to_string()
                    };

                    let _ = state.events_tx.send(BusEvent::Alert {
                        level: if current_state == BusState::Online { "INFO".into() } else { "WARN".into() },
                        message: format!("Bus state -> {:?}{detail}", current_state),
                    });
                }
                let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
                state.last_update_ms.store(now.as_millis() as u64, Relaxed);
                let telem = BusTelemetry {
                    state: current_state,
                    total_found: readings.len(),
                    sensors: readings,
                    crc_errors_in_cycle: crc_errs,
                    missing_sensors_in_cycle: missing_cnt,
                    timestamp_ns: now.as_nanos(),
                    urgent,
                };
                *state.latest.write().await = Some(telem.clone());
                let _ = state.events_tx.send(BusEvent::Telemetry(telem));
            }
            Err(reason) => {
                port_opt = None;
                missed_polls = missed_polls.saturating_add(1);
                state.io_errors_total.fetch_add(1, Relaxed);
                state.port_reconnects.fetch_add(1, Relaxed);
                let _ = state.events_tx.send(BusEvent::Alert { level: "WARN".into(), message: format!("1-Wire fault: {reason}") });
                if missed_polls >= cfg.comm_lost_threshold && current_state != BusState::BusLost {
                    current_state = BusState::BusLost;
                    prev_missing.clear();
                    state.bus_lost_events.fetch_add(1, Relaxed);
                    state.missing_sensors_total.store(names.len() as u64, Relaxed);
                    let _ = state.events_tx.send(BusEvent::Alert { level: "CRIT".into(), message: format!("BUS_LOST: {reason}") });
                    let now_ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
                    let telem = BusTelemetry {
                        state: BusState::BusLost,
                        sensors: Vec::new(),
                        total_found: 0,
                        crc_errors_in_cycle: 0,
                        missing_sensors_in_cycle: names.len(),
                        timestamp_ns: now_ns,
                        urgent: true,
                    };
                    *state.latest.write().await = Some(telem.clone());
                    let _ = state.events_tx.send(BusEvent::Telemetry(telem));
                }
                sleep(Duration::from_secs(2)).await;
            }
        }
    }
}
