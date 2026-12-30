//! Reference-counted claims that tasks can wait on to become empty or non-empty.

use tokio::sync::watch;

#[derive(Clone, Default)]
pub struct Claims(watch::Sender<usize>);

/// Active claim that decrements its [`Claims`] counter when dropped.
pub struct Claim(watch::Sender<usize>);

impl Claims {
    pub fn claim(&self) -> Claim {
        self.0.send_modify(|count| *count += 1);
        Claim(self.0.clone())
    }

    /// Waits until no claims are held.
    pub async fn none(&self) {
        self.wait_for(|count| count == 0).await;
    }

    /// Waits until at least one claim is held.
    pub async fn any(&self) {
        self.wait_for(|count| count > 0).await;
    }

    async fn wait_for(&self, condition: impl Fn(usize) -> bool) {
        let mut counter = self.0.subscribe();
        counter
            .wait_for(|count| condition(*count))
            .await
            .expect("this holds the sender");
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.0.send_modify(|count| *count -= 1);
    }
}
