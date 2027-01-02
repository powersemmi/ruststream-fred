//! An ACL user of the server, for the tests of what a missing right does.

use std::error::Error;
use std::hash::{BuildHasher, RandomState};
use std::panic::{self, AssertUnwindSafe};
use std::sync::LazyLock;

use fred::interfaces::ClientLike;
use fred::types::{ClusterHash, CustomCommand, Value};
use futures::FutureExt;
use ruststream::{Broker, ConnectedBroker};
use ruststream_fred::{ConnectedRedisBroker, RedisBroker};

/// The password of every user [`with_user`] makes, drawn once for the test run.
pub(crate) fn password() -> &'static str {
    static PASSWORD: LazyLock<String> =
        LazyLock::new(|| format!("{:016x}", RandomState::new().hash_one(())));
    &PASSWORD
}

/// Sends `ACL <args>`.
pub(crate) async fn acl(admin: &ConnectedRedisBroker, args: &[&str]) -> Result<(), Box<dyn Error>> {
    let command = CustomCommand::new_static("ACL", ClusterHash::Random, false);
    let _: Value = admin.pool_handle()?.custom(command, args.to_vec()).await?;
    Ok(())
}

/// Runs `body` with `user` on the server, allowed `+@all` and then `rules`, and takes the user
/// away, after a panic too.
pub(crate) async fn with_user<F>(
    url: &str,
    user: &str,
    rules: &[&str],
    body: F,
) -> Result<(), Box<dyn Error>>
where
    F: AsyncFnOnce(ConnectedRedisBroker, &ConnectedRedisBroker),
{
    let admin = RedisBroker::standalone(url).connect().await?;
    let password = password();
    let granted = format!(">{password}");
    let mut setup = vec![
        "SETUSER", user, "reset", "on", &granted, "~*", "&*", "+@all",
    ];
    setup.extend_from_slice(rules);
    acl(&admin, &setup).await?;
    let ran = AssertUnwindSafe(async {
        let broker = RedisBroker::standalone(url)
            .credentials(user, password)
            .connect()
            .await
            .expect("connect as the user");
        body(broker, &admin).await;
    })
    .catch_unwind()
    .await;
    acl(&admin, &["DELUSER", user]).await?;
    ran.unwrap_or_else(|failed| panic::resume_unwind(failed));
    admin.shutdown().await?;
    Ok(())
}
