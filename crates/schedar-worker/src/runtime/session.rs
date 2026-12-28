use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use schedar_core::HEARTBEAT_INTERVAL_SECS;
use schedar_proto::v1;
use schedar_proto::v1::worker_service_client::WorkerServiceClient;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::metadata::MetadataValue;
use tonic::{Request, Streaming};
use tracing::{debug, info, warn};

use crate::error::WorkerError;
use crate::tls::connect_grpc_channel;

use super::drain::flush_remaining;
use super::{
    lock_unpoisoned, wrap_worker_message, DrainState, SessionOutcome, StreamChannels, WorkerAgent,
    CONNECT_TIMEOUT, SHUTDOWN_FLUSH_TIMEOUT, WIRE_QUEUE_CAPACITY,
};

impl WorkerAgent {
    pub(super) async fn connect_and_serve(
        &self,
        shutdown: &CancellationToken,
        channels: &mut StreamChannels<'_>,
        drain_state: &mut DrainState,
        registered: &mut bool,
    ) -> Result<SessionOutcome, WorkerError> {
        let channel = connect_grpc_channel(
            &self.config.server_addr,
            self.config.tls.as_ref(),
            CONNECT_TIMEOUT,
        )
        .await?;

        let mut client = WorkerServiceClient::new(channel);
        let (wire_tx, wire_rx) = mpsc::channel::<v1::WorkerMessage>(WIRE_QUEUE_CAPACITY);

        let register_req = self.build_register_request();
        wire_tx
            .send(wrap_worker_message(v1::worker_message::Payload::Register(
                register_req,
            )))
            .await
            .map_err(|_| tonic::Status::unavailable("outbound stream closed before register"))?;

        let request = self.build_connect_request(wire_rx)?;
        let response = client.connect_stream(request).await?;
        let mut inbound: Streaming<v1::SchedulerMessage> = response.into_inner();

        let Some(register_ack) = self
            .await_register_ack(shutdown, &mut inbound, channels.control_tx, drain_state)
            .await?
        else {
            return Ok(SessionOutcome::Disconnected);
        };

        if !register_ack.accepted {
            return Err(WorkerError::RegistrationRejected(
                register_ack.reject_reason,
            ));
        }

        *registered = true;
        self.record_registration(&register_ack);

        let hb_ms = if register_ack.heartbeat_interval_ms > 0 {
            u64::from(register_ack.heartbeat_interval_ms)
        } else {
            (HEARTBEAT_INTERVAL_SECS as u64) * 1_000
        };
        let mut heartbeat_tick = tokio::time::interval(Duration::from_millis(hb_ms));
        heartbeat_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Skip immediate tick right after registration.
        heartbeat_tick.tick().await;

        let mut drain_poll = tokio::time::interval(Duration::from_millis(100));
        drain_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            if self.draining.load(Ordering::SeqCst) {
                if self.active_task_count() == 0 {
                    flush_remaining(
                        &wire_tx,
                        channels.control_rx,
                        channels.log_rx,
                        SHUTDOWN_FLUSH_TIMEOUT,
                    )
                    .await;
                    // Half-close outbound stream and wait for the server to finish processing
                    // flushed terminal frames before dropping `inbound` (avoiding HTTP/2 RST_STREAM).
                    drop(wire_tx);
                    let _ = tokio::time::timeout(SHUTDOWN_FLUSH_TIMEOUT, async {
                        while let Ok(Some(_)) = inbound.message().await {}
                    })
                    .await;
                    return Ok(SessionOutcome::ShutdownComplete);
                }
                self.cancel_if_drain_expired(drain_state);
            }

            // Strictly drain any ready control messages ahead of log traffic, while ensuring
            // flushed tail logs precede `TaskCompleted`.
            while let Ok(ctrl_msg) = channels.control_rx.try_recv() {
                if !send_control_message(ctrl_msg, &wire_tx, channels.log_rx).await {
                    return Ok(SessionOutcome::Disconnected);
                }
            }

            tokio::select! {
                biased;

                _ = shutdown.cancelled(), if !self.draining.load(Ordering::SeqCst) => {
                    self.begin_drain(channels.control_tx, drain_state);
                }

                inbound_res = inbound.message() => {
                    match inbound_res {
                        Ok(Some(msg)) => {
                            if let Some(outcome) = self.handle_scheduler_message(
                                msg,
                                channels.control_tx,
                                channels.log_tx,
                            ) {
                                return Ok(outcome);
                            }
                        }
                        Ok(None) => return Ok(SessionOutcome::Disconnected),
                        Err(status) => return Err(WorkerError::from(status)),
                    }
                }

                _ = heartbeat_tick.tick() => {
                    let (used_slots, active_attempt_ids) = self.active_snapshot();
                    let hb = v1::Heartbeat {
                        used_slots,
                        max_slots: self.config.max_slots,
                        active_attempt_ids,
                        metrics: None,
                    };
                    if wire_tx
                        .send(wrap_worker_message(v1::worker_message::Payload::Heartbeat(hb)))
                        .await
                        .is_err()
                    {
                        return Ok(SessionOutcome::Disconnected);
                    }
                }

                Some(ctrl_msg) = channels.control_rx.recv() => {
                    if !send_control_message(ctrl_msg, &wire_tx, channels.log_rx).await {
                        return Ok(SessionOutcome::Disconnected);
                    }
                }

                Some(batch) = channels.log_rx.recv() => {
                    if wire_tx
                        .send(wrap_worker_message(v1::worker_message::Payload::LogBatch(batch)))
                        .await
                        .is_err()
                    {
                        return Ok(SessionOutcome::Disconnected);
                    }
                }

                _ = drain_poll.tick(), if self.draining.load(Ordering::SeqCst) => {}
            }
        }
    }

    fn build_connect_request(
        &self,
        wire_rx: mpsc::Receiver<v1::WorkerMessage>,
    ) -> Result<Request<ReceiverStream<v1::WorkerMessage>>, WorkerError> {
        let mut request = Request::new(ReceiverStream::new(wire_rx));
        if let Some(ref token) = self.config.auth_token {
            let trimmed = token.trim();
            if !trimmed.is_empty() {
                let header_val = format!("Bearer {trimmed}");
                let metadata_val = MetadataValue::try_from(header_val.as_str()).map_err(|e| {
                    WorkerError::InvalidConfig(format!("invalid auth_token metadata value: {e}"))
                })?;
                request.metadata_mut().insert("authorization", metadata_val);
            }
        }
        Ok(request)
    }

    async fn await_register_ack(
        &self,
        shutdown: &CancellationToken,
        inbound: &mut Streaming<v1::SchedulerMessage>,
        control_tx: &mpsc::Sender<v1::WorkerMessage>,
        drain_state: &mut DrainState,
    ) -> Result<Option<v1::RegisterAck>, WorkerError> {
        tokio::select! {
            _ = shutdown.cancelled() => {
                self.begin_drain(control_tx, drain_state);
                Ok(None)
            }
            msg = inbound.message() => {
                match msg? {
                    Some(frame) => match frame.payload {
                        Some(v1::scheduler_message::Payload::RegisterAck(ack)) => Ok(Some(ack)),
                        other => Err(WorkerError::from(tonic::Status::internal(format!(
                            "expected RegisterAck as first frame, got {other:?}"
                        )))),
                    },
                    None => Ok(None),
                }
            }
        }
    }

    fn record_registration(&self, register_ack: &v1::RegisterAck) {
        {
            let mut wid = lock_unpoisoned(&self.worker_id);
            *wid = Some(register_ack.worker_id.clone());
        }

        info!(
            worker_key = %self.config.worker_key,
            worker_id = %register_ack.worker_id,
            scheduler_id = %register_ack.scheduler_id,
            heartbeat_interval_ms = register_ack.heartbeat_interval_ms,
            revoked = register_ack.revoke_attempt_ids.len(),
            "registered with scheduler"
        );

        for attempt_id in &register_ack.revoke_attempt_ids {
            warn!(attempt_id = %attempt_id, "revoking attempt rejected during registration");
            self.cancel_attempt(attempt_id, None);
        }
    }

    fn cancel_if_drain_expired(&self, drain_state: &mut DrainState) {
        if let Some(deadline) = drain_state.deadline {
            if Instant::now() >= deadline && !drain_state.force_cancel_sent {
                drain_state.force_cancel_sent = true;
                let remaining = self.active_attempt_ids();
                warn!(
                    count = remaining.len(),
                    "shutdown grace period expired; canceling remaining tasks"
                );
                for attempt_id in remaining {
                    self.cancel_attempt(&attempt_id, Some(self.config.cancel_grace_period_ms));
                }
            }
        }
    }

    fn handle_scheduler_message(
        &self,
        msg: v1::SchedulerMessage,
        control_tx: &mpsc::Sender<v1::WorkerMessage>,
        log_tx: &mpsc::Sender<v1::LogBatch>,
    ) -> Option<SessionOutcome> {
        let payload = msg.payload?;
        match payload {
            v1::scheduler_message::Payload::DispatchTask(task) => {
                self.handle_dispatch_task(task, control_tx, log_tx);
            }
            v1::scheduler_message::Payload::CancelTask(cancel) => {
                info!(
                    attempt_id = %cancel.attempt_id,
                    reason = cancel.reason,
                    grace_period_ms = cancel.grace_period_ms,
                    "received CancelTask"
                );
                let grace = (cancel.grace_period_ms > 0).then_some(cancel.grace_period_ms);
                self.cancel_attempt(&cancel.attempt_id, grace);
            }
            v1::scheduler_message::Payload::HeartbeatAck(ack) => {
                for attempt_id in ack.revoke_attempt_ids {
                    warn!(attempt_id = %attempt_id, "revoking attempt requested by HeartbeatAck");
                    self.cancel_attempt(&attempt_id, None);
                }
            }
            v1::scheduler_message::Payload::GoAway(go_away) => {
                info!(
                    reason = %go_away.reason,
                    reconnect_delay_ms = go_away.reconnect_delay_ms,
                    "scheduler sent GoAway"
                );
                return Some(SessionOutcome::GoAway {
                    reconnect_delay_ms: go_away.reconnect_delay_ms,
                });
            }
            v1::scheduler_message::Payload::DrainAck(ack) => {
                debug!(accepted = ack.accepted, "received DrainAck");
            }
            v1::scheduler_message::Payload::LogAck(ack) => {
                debug!(
                    attempt_id = %ack.attempt_id,
                    acked_seq = ack.acked_seq,
                    "received LogAck"
                );
            }
            v1::scheduler_message::Payload::SpawnSubtasksAck(ack) => {
                debug!(
                    batch_id = %ack.batch_id,
                    accepted = ack.accepted,
                    "received SpawnSubtasksAck"
                );
                let tx = {
                    let mut map = lock_unpoisoned(&self.pending_spawns);
                    map.remove(&ack.batch_id)
                };
                if let Some(sender) = tx {
                    let _ = sender.send(ack);
                }
            }
            v1::scheduler_message::Payload::RegisterAck(_) => {}
        }
        None
    }
}

/// Sends a control message on the wire, draining any immediately queued log batches first when
/// the frame is `TaskCompleted` so tail logs are not overtaken by the terminal status.
pub(super) async fn send_control_message(
    ctrl_msg: v1::WorkerMessage,
    wire_tx: &mpsc::Sender<v1::WorkerMessage>,
    log_rx: &mut mpsc::Receiver<v1::LogBatch>,
) -> bool {
    if matches!(
        ctrl_msg.payload,
        Some(v1::worker_message::Payload::TaskCompleted(_))
    ) {
        while let Ok(batch) = log_rx.try_recv() {
            if wire_tx
                .send(wrap_worker_message(v1::worker_message::Payload::LogBatch(
                    batch,
                )))
                .await
                .is_err()
            {
                return false;
            }
        }
    }
    wire_tx.send(ctrl_msg).await.is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn task_completed_drains_ready_log_batches_first() {
        let (wire_tx, mut wire_rx) = mpsc::channel(8);
        let (log_tx, mut log_rx) = mpsc::channel(8);

        log_tx
            .send(v1::LogBatch {
                attempt_id: "att-1".to_string(),
                seq_start: 1,
                chunks: vec![v1::LogChunk {
                    seq: 1,
                    stream: v1::LogStream::Stdout as i32,
                    timestamp_ms: 0,
                    data: b"tail".to_vec(),
                }],
            })
            .await
            .unwrap();

        let done = wrap_worker_message(v1::worker_message::Payload::TaskCompleted(
            v1::TaskCompleted {
                attempt_id: "att-1".to_string(),
                task_instance_id: "ti-1".to_string(),
                status: v1::TaskTerminalStatus::Succeeded as i32,
                exit_code: Some(0),
                error_code: String::new(),
                error_message: String::new(),
                output_json: String::new(),
                finished_at_ms: 0,
                metrics: None,
            },
        ));

        assert!(send_control_message(done, &wire_tx, &mut log_rx).await);

        let first = wire_rx.recv().await.unwrap();
        let second = wire_rx.recv().await.unwrap();
        assert!(matches!(
            first.payload,
            Some(v1::worker_message::Payload::LogBatch(_))
        ));
        assert!(matches!(
            second.payload,
            Some(v1::worker_message::Payload::TaskCompleted(_))
        ));
    }
}
