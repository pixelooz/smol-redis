use std::{collections::VecDeque, sync::Mutex};

use tokio::sync::Notify;

pub struct MpscChannel<T> {
    values: Mutex<VecDeque<T>>,
    notify: Notify,
}

impl<T> MpscChannel<T> {
    pub fn send(&self, value: T) {
        self.values.lock().unwrap().push_back(value);
        self.notify.notify_one();
    }

    pub async fn recv(&self) -> T {
        loop {
            if let Some(value) = self.values.lock().unwrap().pop_front() {
                return value;
            }
            self.notify.notified().await;
        }
    }
}

pub struct MpmcChannel<T> {
    values: Mutex<VecDeque<T>>,
    notify: Notify,
}

impl<T> MpmcChannel<T> {
    pub fn send(&self, value: T) {
        self.values.lock().unwrap().push_back(value);
        self.notify.notify_one();
    }

    fn try_recv(&self) -> Option<T> {
        let mut value = self.values.lock().unwrap();
        value.pop_front()
    }

    pub async fn recv(&self) -> T {
        let future = self.notify.notified();
        tokio::pin!(future);
        loop {
            future.as_mut().enable();
            if let Some(value) = self.try_recv() {
                return value;
            }
            future.as_mut().await;
            future.set(self.notify.notified());
        }
    }
}
