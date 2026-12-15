use crate::models::{BusCmd, BusEvent, MqttConfig, SharedState};
use rumqttc::{AsyncClient, Event, Incoming, MqttOptions, QoS};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;

pub async fn run_mqtt(cfg: MqttConfig, state: Arc<SharedState>, mut rx: broadcast::Receiver<BusEvent>) {
    if !cfg.enabled {
        state.mqtt_ok.store(false, Relaxed);
        return;
    }
    let mut opts = MqttOptions::new(&cfg.client_id, &cfg.broker_host, cfg.broker_port);
    opts.set_keep_alive(Duration::from_secs(15));
    if !cfg.username.is_empty() { opts.set_credentials(&cfg.username, &cfg.password); }

    let (client, mut eventloop) = AsyncClient::new(opts, 64);
    let status_topic = format!("{}/status", cfg.topic_prefix);
    let cmd_topic = format!("{}/cmd", cfg.topic_prefix);

    let state_loop = state.clone();
    let cmd_sub = cmd_topic.clone();
    let client_sub = client.clone();

    tokio::spawn(async move {
        loop {
            match eventloop.poll().await {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                    state_loop.mqtt_ok.store(true, Relaxed);
                    state_loop.mqtt_ever_ok.store(true, Relaxed);
                    let _ = client_sub.subscribe(&cmd_sub, QoS::AtLeastOnce).await;
                }
                Ok(Event::Incoming(Incoming::Publish(p))) => {
                    match String::from_utf8_lossy(&p.payload).trim() {
                        "poll" => { let _ = state_loop.cmd_tx.send(BusCmd::PollNow).await; }
                        "reset" => { let _ = state_loop.cmd_tx.send(BusCmd::ResetAdapter).await; }
                        _ => {}
                    }
                }
                Err(_) => {
                    state_loop.mqtt_ok.store(false, Relaxed);
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
                _ => {}
            }
        }
    });

    loop {
        match rx.recv().await {
            Ok(BusEvent::Telemetry(t)) => {
                let mut all_ok = true;
                match serde_json::to_vec(&t) {
                    Ok(json) => {
                        if client.publish(&status_topic, QoS::AtMostOnce, false, json).await.is_err() {
                            all_ok = false;
                        }
                    }
                    Err(e) => {
                        all_ok = false;
                        eprintln!("Failed to serialize MQTT status JSON: {e}");
                    }
                }
                for s in &t.sensors {
                    let topic = format!("{}/sensor/{}", cfg.topic_prefix, s.name);
                    if client.publish(&topic, QoS::AtMostOnce, false, format!("{:.2}", s.temp_c)).await.is_err() {
                        all_ok = false;
                    }
                }
                state.mqtt_ok.store(all_ok, Relaxed);
                if all_ok {
                    state.mqtt_ever_ok.store(true, Relaxed);
                }
            }
            Err(broadcast::error::RecvError::Lagged(_)) => {}
            Err(broadcast::error::RecvError::Closed) => break,
            _ => {}
        }
    }
}
