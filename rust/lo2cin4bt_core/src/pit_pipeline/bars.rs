use super::PitError;

/// One completed input or aggregate for one instrument. Timestamps denote
/// [open, close) and may span more than one exchange session.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FlowBar {
    pub bar_open_ts: i64,
    pub bar_close_ts: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub dollar_volume: f64,
}

impl FlowBar {
    /// Use close times volume as an explicit proxy when turnover is unavailable.
    /// When actual turnover exists, supply dollar_volume directly instead.
    pub fn from_ohlcv(
        bar_open_ts: i64,
        bar_close_ts: i64,
        open: f64,
        high: f64,
        low: f64,
        close: f64,
        volume: f64,
    ) -> Self {
        Self {
            bar_open_ts,
            bar_close_ts,
            open,
            high,
            low,
            close,
            volume,
            dollar_volume: close * volume,
        }
    }

    fn validate(&self) -> Result<(), PitError> {
        if self.bar_open_ts >= self.bar_close_ts
            || ![
                self.open,
                self.high,
                self.low,
                self.close,
                self.volume,
                self.dollar_volume,
            ]
            .into_iter()
            .all(f64::is_finite)
            || self.low > self.open.min(self.close)
            || self.high < self.open.max(self.close)
            || self.volume < 0.0
            || self.dollar_volume < 0.0
            || (self.volume == 0.0 && self.dollar_volume != 0.0)
        {
            return Err(PitError::Invalid("invalid OHLCV or flow"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Flow {
    Dollars,
    Volume,
}

#[derive(Debug, Default, PartialEq)]
pub struct FlowBars {
    pub closed: Vec<FlowBar>,
    pub residual: Option<FlowBar>,
}

/// Keep this state across file and session boundaries. Consume each source
/// bar whole, including any overshoot. Never turn a residual into a closed bar.
pub struct BarBuilder {
    flow: Flow,
    threshold: f64,
    last_close: Option<i64>,
    residual: Option<FlowBar>,
}

impl BarBuilder {
    pub fn new(flow: Flow, threshold: f64) -> Result<Self, PitError> {
        positive_threshold(threshold)?;
        Ok(Self {
            flow,
            threshold,
            last_close: None,
            residual: None,
        })
    }

    pub fn residual(&self) -> Option<FlowBar> {
        self.residual
    }

    pub fn push(&mut self, input: FlowBar) -> Result<Option<FlowBar>, PitError> {
        input.validate()?;
        if self.last_close.is_some_and(|ts| ts > input.bar_open_ts) {
            return Err(PitError::Invalid("overlapping or unordered input bars"));
        }
        let mut bar = input;
        if let Some(prev) = self.residual {
            bar.bar_open_ts = prev.bar_open_ts;
            bar.open = prev.open;
            bar.high = prev.high.max(input.high);
            bar.low = prev.low.min(input.low);
            bar.volume += prev.volume;
            bar.dollar_volume += prev.dollar_volume;
            if !bar.volume.is_finite() || !bar.dollar_volume.is_finite() {
                return Err(PitError::Invalid("flow overflow"));
            }
        }
        self.last_close = Some(bar.bar_close_ts);
        let total = match self.flow {
            Flow::Dollars => bar.dollar_volume,
            Flow::Volume => bar.volume,
        };
        self.residual = (total < self.threshold).then_some(bar);
        Ok((total >= self.threshold).then_some(bar))
    }
}

fn positive_threshold(threshold: f64) -> Result<(), PitError> {
    if !threshold.is_finite() || threshold <= 0.0 {
        return Err(PitError::Invalid("expected a finite positive threshold"));
    }
    Ok(())
}

fn build(inputs: &[FlowBar], flow: Flow, threshold: f64) -> Result<FlowBars, PitError> {
    let mut builder = BarBuilder::new(flow, threshold)?;
    let mut closed = Vec::new();
    for &input in inputs {
        if let Some(bar) = builder.push(input)? {
            closed.push(bar);
        }
    }
    Ok(FlowBars {
        closed,
        residual: builder.residual(),
    })
}

pub fn build_dollar_bars(inputs: &[FlowBar], threshold: f64) -> Result<FlowBars, PitError> {
    build(inputs, Flow::Dollars, threshold)
}

pub fn build_volume_bars(inputs: &[FlowBar], threshold: f64) -> Result<FlowBars, PitError> {
    build(inputs, Flow::Volume, threshold)
}

/// Symmetric CUSUM on successive changes in timestamped levels. For log
/// returns supply log prices. Only the side strictly crossing its bound resets.
pub fn cusum_filter(levels: &[(i64, f64)], threshold: f64) -> Result<Vec<i64>, PitError> {
    positive_threshold(threshold)?;
    if levels.iter().any(|(_, x)| !x.is_finite()) {
        return Err(PitError::Invalid("non-finite CUSUM level"));
    }
    let mut events = Vec::new();
    let (mut up, mut down) = (0.0, 0.0);
    for pair in levels.windows(2) {
        let [(previous, x), (ts, y)] = [pair[0], pair[1]];
        if ts <= previous {
            return Err(PitError::Invalid("CUSUM timestamps must increase"));
        }
        let delta = y - x;
        up = (up + delta).max(0.0);
        down = (down + delta).min(0.0);
        if !up.is_finite() || !down.is_finite() {
            return Err(PitError::Invalid("CUSUM overflow"));
        }
        if down < -threshold {
            down = 0.0;
            events.push(ts);
        } else if up > threshold {
            up = 0.0;
            events.push(ts);
        }
    }
    Ok(events)
}
