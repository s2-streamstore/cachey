use serde::{Deserialize, Serialize};

/// Per-priority utilization of Cachey's response memory admission budget, as reported by `/stats`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ResponseMemoryUtilization {
    pub normal: f64,
    pub high: f64,
}

/// JSON payload returned by Cachey's `/stats` endpoint.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Stats {
    pub egress_throughput_10s_bps: f64,
    pub ingress_throughput_10s_bps: f64,
    pub response_memory_utilization: ResponseMemoryUtilization,
}

#[cfg(test)]
mod tests {
    use super::{ResponseMemoryUtilization, Stats};

    #[test]
    fn stats_json_roundtrip() {
        let stats = Stats {
            egress_throughput_10s_bps: 123.5,
            ingress_throughput_10s_bps: 456.25,
            response_memory_utilization: ResponseMemoryUtilization {
                normal: 0.4,
                high: 0.85,
            },
        };
        let encoded = serde_json::to_string(&stats).unwrap();
        let decoded: Stats = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, stats);
        assert_eq!(
            serde_json::from_str::<Stats>("{}").unwrap(),
            Stats::default()
        );
        assert_eq!(
            serde_json::from_str::<Stats>(r#"{"egress_throughput_10s_bps":12.5}"#).unwrap(),
            Stats {
                egress_throughput_10s_bps: 12.5,
                ..Stats::default()
            }
        );
    }
}
