//! 仿 `vcptoolbox/rust-vexus-lite/src/task_lifecycle.rs` 的异步生命周期闸门。
//!
//! 职责：
//! - RAII `TaskAdmission` 跟踪在飞请求数（panic/abort/正常完成都会自动归还，绝不泄漏计数）
//! - `max_inflight` 并发上限闸门（超限立即快速返回，不堆积无界 tokio task / 线程）
//! - `close_and_wait(grace)` 支持 SIGHUP/SIGTERM 平滑停机，优雅排空在飞请求

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

pub struct TaskLifecycle {
    active: AtomicUsize,
    max_inflight: AtomicUsize,
    closed: AtomicBool,
    changed: Notify,
}

pub struct TaskAdmission {
    lifecycle: Arc<TaskLifecycle>,
}

impl TaskLifecycle {
    pub fn new(max_inflight: usize) -> Arc<Self> {
        Arc::new(Self {
            active: AtomicUsize::new(0),
            max_inflight: AtomicUsize::new(max_inflight.max(1)),
            closed: AtomicBool::new(false),
            changed: Notify::new(),
        })
    }

    pub fn set_max_inflight(&self, max_inflight: usize) {
        self.max_inflight.store(max_inflight.max(1), Ordering::Release);
    }

    pub fn active_count(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub fn try_admit(self: &Arc<Self>) -> Result<TaskAdmission, AdmitReject> {
        if self.closed.load(Ordering::Acquire) {
            return Err(AdmitReject::ShuttingDown);
        }
        let limit = self.max_inflight.load(Ordering::Acquire);
        loop {
            let cur = self.active.load(Ordering::Acquire);
            if cur >= limit {
                return Err(AdmitReject::Overloaded);
            }
            if self
                .active
                .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                if self.closed.load(Ordering::Acquire) {
                    self.active.fetch_sub(1, Ordering::AcqRel);
                    self.changed.notify_waiters();
                    return Err(AdmitReject::ShuttingDown);
                }
                return Ok(TaskAdmission {
                    lifecycle: Arc::clone(self),
                });
            }
        }
    }

    pub async fn close_and_wait(&self, grace: Duration) -> bool {
        self.closed.store(true, Ordering::Release);
        self.changed.notify_waiters();
        let deadline = tokio::time::Instant::now() + grace;
        while self.active.load(Ordering::Acquire) > 0 {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return false;
            }
            let _ = tokio::time::timeout(deadline - now, self.changed.notified()).await;
        }
        true
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmitReject {
    Overloaded,
    ShuttingDown,
}

impl Drop for TaskAdmission {
    fn drop(&mut self) {
        self.lifecycle.active.fetch_sub(1, Ordering::AcqRel);
        self.lifecycle.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn admit_rejects_above_limit_and_recovers_on_drop() {
        let lc = TaskLifecycle::new(2);
        let a1 = lc.try_admit().unwrap();
        let a2 = lc.try_admit().unwrap();
        assert_eq!(lc.try_admit().err(), Some(AdmitReject::Overloaded));
        drop(a1);
        let _a3 = lc.try_admit().unwrap();
        drop(a2);
    }

    #[tokio::test]
    async fn close_and_wait_drains_inflight() {
        let lc = TaskLifecycle::new(4);
        let a = lc.try_admit().unwrap();
        assert_eq!(lc.active_count(), 1);
        let lc2 = Arc::clone(&lc);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            drop(a);
        });
        assert!(lc2.close_and_wait(Duration::from_secs(1)).await);
        assert_eq!(lc.active_count(), 0);
        assert_eq!(lc.try_admit().err(), Some(AdmitReject::ShuttingDown));
    }
}
