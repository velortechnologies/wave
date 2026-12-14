macro_rules! metric {
    ($out:expr,$name:literal,$ty:literal,$help:literal,$value:expr) => {
        writeln!(
            $out,
            concat!(
                "# HELP wave_",
                $name,
                " ",
                $help,
                "\n# TYPE wave_",
                $name,
                " ",
                $ty,
                "\nwave_",
                $name,
                " {}"
            ),
            $value
        )
        .expect("write to string")
    };
}
use super::Snapshot;
use std::fmt::Write;

impl Snapshot<'_> {
    pub(super) fn prometheus(&self) -> Vec<u8> {
        let mut out = String::with_capacity(2500);
        metric!(
            out,
            "process_uptime_seconds",
            "gauge",
            "Monotonic seconds since broker start.",
            self.uptime
        );
        writeln!(out,"# HELP wave_clients Active local client sessions.\n# TYPE wave_clients gauge\nwave_clients{{protocol=\"psrt\"}} {}\nwave_clients{{protocol=\"mqtt\"}} {}",self.psrt,self.mqtt).expect("write to string");
        metric!(
            out,
            "subscriptions",
            "gauge",
            "Current subscription filters including offline sessions.",
            self.subscriptions
        );
        metric!(
            out,
            "queued_frames",
            "gauge",
            "Frames in socket output queues.",
            self.queued
        );
        metric!(
            out,
            "queued_bytes",
            "gauge",
            "Bytes accounted to socket output queues.",
            self.bytes
        );
        let peers = self.peers.as_ref().and_then(serde_json::Value::as_object);
        metric!(
            out,
            "replication_peers",
            "gauge",
            "Configured replication peers.",
            peers.map_or(0, serde_json::Map::len)
        );
        metric!(
            out,
            "replication_peers_up",
            "gauge",
            "Connected replication peers.",
            peers.map_or(0, |map| map
                .values()
                .filter(|v| v.as_bool() == Some(true))
                .count())
        );
        self.counters(&mut out);
        out.into_bytes()
    }
    fn counters(&self, out: &mut String) {
        let stats = self.stats;
        metric!(
            out,
            "published_messages_total",
            "counter",
            "Publications accepted for routing.",
            stats.published
        );
        metric!(
            out,
            "published_bytes_total",
            "counter",
            "Accepted publication payload bytes.",
            stats.pub_bytes
        );
        metric!(
            out,
            "sent_messages_total",
            "counter",
            "Outbound message dispatches, not delivery acknowledgements.",
            stats.sent
        );
        metric!(
            out,
            "sent_bytes_total",
            "counter",
            "Outbound dispatched payload bytes.",
            stats.sent_bytes
        );
        metric!(
            out,
            "subscription_operations_total",
            "counter",
            "Subscription and unsubscription operations.",
            stats.sub_ops
        );
        metric!(
            out,
            "dropped_total",
            "counter",
            "Drop events recorded by the broker.",
            stats.dropped
        );
        metric!(
            out,
            "rejected_total",
            "counter",
            "Rejection events recorded by the broker.",
            stats.rejected
        );
        metric!(
            out,
            "dispatch_seconds_total",
            "counter",
            "Cumulative broker dispatch time in seconds.",
            format_args!(
                "{}.{:06}",
                stats.send_us / 1_000_000,
                stats.send_us % 1_000_000
            )
        );
    }
}
