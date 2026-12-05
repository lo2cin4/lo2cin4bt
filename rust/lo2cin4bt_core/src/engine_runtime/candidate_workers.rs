use super::EngineRuntimeError;
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

pub(super) fn width(candidate_count: usize, source_rows: u64) -> usize {
    let available = std::thread::available_parallelism().map_or(1, usize::from);
    let configured = std::env::var("LO2CIN4BT_CANDIDATE_THREADS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(available);
    let row_budget = 1_000_000 / source_rows.max(1);
    configured.clamp(1, 4).min(row_budget.max(1) as usize).min(candidate_count.max(1))
}

/// Workers own independent accounts. Only this thread calls user callbacks and
/// accepts results, in input order, so callback state and error order stay stable.
pub(super) fn ordered<T: Send>(
    indices: std::ops::Range<usize>,
    workers: usize,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
    execute: &(impl Fn(usize, &dyn Fn() -> bool, &dyn Fn(Value)) -> Result<T, EngineRuntimeError> + Sync),
    mut accept: impl FnMut(usize, T) -> Result<(), EngineRuntimeError>,
) -> Result<(), EngineRuntimeError> {
    if workers <= 1 {
        for index in indices {
            if canceled() {
                return Err(EngineRuntimeError::Canceled);
            }
            accept(index, execute(index, canceled, progress)?)?;
        }
        return Ok(());
    }

    let mut indices = indices;
    loop {
        let wave: Vec<_> = indices.by_ref().take(workers).collect();
        if wave.is_empty() {
            return Ok(());
        }
        if canceled() {
            return Err(EngineRuntimeError::Canceled);
        }
        let stop = AtomicBool::new(false);
        let values = std::thread::scope(|scope| {
            let (sender, receiver) = mpsc::sync_channel::<Value>(128);
            let handles = wave.iter().map(|&index| {
                let sender = sender.clone();
                let stop = &stop;
                scope.spawn(move || execute(index, &|| stop.load(Ordering::Relaxed), &|event| {
                    let _ = sender.send(event);
                }))
            }).collect::<Vec<_>>();
            drop(sender);
            loop {
                if canceled() {
                    stop.store(true, Ordering::Relaxed);
                }
                match receiver.recv_timeout(Duration::from_millis(30)) {
                    Ok(event) => progress(event),
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                }
            }
            handles.into_iter().map(|handle| {
                handle.join().map_err(|_| EngineRuntimeError::Accounting("candidate worker panicked".into()))?
            }).collect::<Result<Vec<_>, _>>()
        })?;
        if canceled() {
            return Err(EngineRuntimeError::Canceled);
        }
        for (index, result) in wave.into_iter().zip(values) {
            accept(index, result)?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn candidate_workers_single_and_parallel_preserve_order_and_exact_values() {
        let run = |workers| {
            let barrier = Barrier::new(workers);
            let mut result = Vec::new();
            ordered(0..8, workers, &|| false, &|_| {}, &|i, _, _| {
                barrier.wait();
                Ok(i as i128 * -819_023_571_123 + 1)
            }, |i, value| {
                result.push((i, value));
                Ok(())
            }).unwrap();
            result
        };
        assert_eq!(run(1), run(4));
    }
}
