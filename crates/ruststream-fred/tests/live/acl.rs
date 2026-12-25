//! An ACL user of the server, for the tests of what a missing right does.

use std::error::Error;
use std::panic::{self, AssertUnwindSafe};

use fred::interfaces::ClientLike;
use fred::types::{ClusterHash, CustomCommand, Value};
use futures::FutureExt;
use ruststream::{Broker, ConnectedBroker};
use ruststream_fred::{ConnectedRedisBroker, RedisBroker};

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
    let mut setup = vec![
        "SETUSER", user, "reset", "on", ">secret", "~*", "&*", "+@all",
    ];
    setup.extend_from_slice(rules);
    acl(&admin, &setup).await?;
    let ran = AssertUnwindSafe(async {
        let broker = RedisBroker::standalone(url)
            .credentials(user, "secret")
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
