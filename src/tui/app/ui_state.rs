//! Presentation data for groups of Activity summary metrics.

/// A titled group of metrics drawn as one panel.
pub struct ActivitySummarySection {
    pub title: &'static str,
    pub metrics: Vec<ActivitySummaryMetric>,
}

/// A label and formatted value for one summary metric.
pub struct ActivitySummaryMetric {
    pub label: &'static str,
    pub value: String,
}

impl ActivitySummaryMetric {
    /// Pair a summary label with a value ready to render.
    pub fn new(label: &'static str, value: String) -> Self {
        Self { label, value }
    }
}
