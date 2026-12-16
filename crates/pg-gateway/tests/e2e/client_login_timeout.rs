//! `client_login_timeout` covers the whole login, in three stages with separate code paths:
//! the startup packet, the password, and getting the first server connection.
//!
//! A stalled client is a real client that stops talking, so the first two stages use a raw TCP
//! socket that sends only part of the login (no client library can be told to stall). The
//! third stage uses a real client blocked behind a full pool.

use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context, Result};
use hcl::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::setup::{
    admin,
    client::{connect_err, GatewayClient},
    config::{with_pool_config, with_pool_defaults, SINGLE_PRIMARY},
    runner,
    wait::{wait_for_pool, wait_until, WAIT},
};

/// Before startup the gateway knows neither user nor database, so only `pool_defaults` applies.
fn login_timeout_config() -> Result<String> {
    with_pool_defaults(
        SINGLE_PRIMARY,
        &[("client_login_timeout_seconds", Value::from(1))],
    )
}

/// Backend messages `(tag, body)` the gateway sent until it closed the socket.
async fn read_until_closed(stream: &mut TcpStream) -> Result<Vec<(u8, Vec<u8>)>> {
    let mut buffer = Vec::new();
    tokio::time::timeout(WAIT, stream.read_to_end(&mut buffer))
        .await
        .context("gateway never closed the connection")?
        .context("read from gateway")?;
    let mut messages = Vec::new();
    let mut rest = buffer.as_slice();
    while rest.len() >= 5 {
        let len = i32::from_be_bytes(rest[1..5].try_into()?) as usize;
        ensure!(rest.len() >= 1 + len, "truncated message from gateway");
        messages.push((rest[0], rest[5..1 + len].to_vec()));
        rest = &rest[1 + len..];
    }
    Ok(messages)
}

/// The `M` (message) field of the gateway's `ErrorResponse`.
fn error_message(messages: &[(u8, Vec<u8>)]) -> Result<String> {
    let Some((_, body)) = messages.iter().find(|(tag, _)| *tag == b'E') else {
        bail!(
            "no ErrorResponse; got tags {:?}",
            messages.iter().map(|(t, _)| *t as char).collect::<String>()
        );
    };
    body.split(|b| *b == 0)
        .find_map(|field| field.strip_prefix(b"M"))
        .map(|m| String::from_utf8_lossy(m).into_owned())
        .context("ErrorResponse without a message")
}

fn startup_packet(user: &str, database: &str) -> Vec<u8> {
    let mut body = 196608_i32.to_be_bytes().to_vec(); // protocol 3.0
    for (key, value) in [("user", user), ("database", database)] {
        body.extend_from_slice(key.as_bytes());
        body.push(0);
        body.extend_from_slice(value.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut packet = ((4 + body.len()) as i32).to_be_bytes().to_vec();
    packet.extend_from_slice(&body);
    packet
}

#[tokio::test]
async fn client_login_timeout_disconnects_a_client_that_never_sends_startup() -> Result<()> {
    runner::run(
        "client_login_timeout_disconnects_a_client_that_never_sends_startup",
        &login_timeout_config()?,
        |context| async move {
            let started = Instant::now();
            let mut stream = TcpStream::connect(context.gateway.address())
                .await
                .context("tcp connect")?;

            // Send nothing at all.
            let messages = read_until_closed(&mut stream).await?;
            let message = error_message(&messages)?;
            ensure!(
                message == "client_login_timeout: startup not completed in time",
                "{message}"
            );
            ensure!(
                started.elapsed() >= Duration::from_secs(1),
                "fired early: {:?}",
                started.elapsed()
            );

            // Never got far enough to be a client or touch a pool; a real client still gets in.
            ensure!(admin::client_states(&context.gateway).await?.is_empty());
            let client = GatewayClient::connect(&context).await?;
            client.pid("after").await?;
            client.close().await;
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn client_login_timeout_disconnects_a_client_that_never_sends_its_password() -> Result<()> {
    runner::run(
        "client_login_timeout_disconnects_a_client_that_never_sends_its_password",
        &login_timeout_config()?,
        |context| async move {
            let started = Instant::now();
            let mut stream = TcpStream::connect(context.gateway.address())
                .await
                .context("tcp connect")?;
            stream
                .write_all(&startup_packet("ats1999", "pg_gateway_test"))
                .await?;

            // The gateway asks for the password (AuthenticationMD5Password); we never answer.
            let messages = read_until_closed(&mut stream).await?;
            ensure!(
                messages.first().map(|(tag, _)| *tag) == Some(b'R'),
                "expected an auth request first"
            );
            let message = error_message(&messages)?;
            ensure!(
                message == "client_login_timeout: password not received in time",
                "{message}"
            );
            ensure!(
                started.elapsed() >= Duration::from_secs(1),
                "fired early: {:?}",
                started.elapsed()
            );

            // No server connection was opened for the unauthenticated client.
            let state = admin::pool_state(&context.gateway).await?;
            ensure!(state.connections_opened == 0, "{state:?}");
            ensure!(admin::client_states(&context.gateway).await?.is_empty());
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn client_login_timeout_disconnects_a_client_still_waiting_for_a_server_connection(
) -> Result<()> {
    let config = with_pool_config(
        &login_timeout_config()?,
        &[
            ("pool_mode", Value::from("session")),
            ("pool_size", Value::from(1)),
            // Warm the only connection up front, so the holder's own login is instant.
            ("min_pool_size", Value::from(1)),
        ],
    )?;
    runner::run(
        "client_login_timeout_disconnects_a_client_still_waiting_for_a_server_connection",
        &config,
        |context| async move {
            wait_for_pool(&context, "warmed up", |p| p.idle == 1).await?;
            let holder = GatewayClient::connect(&context).await?;
            let pid = holder.pid("holder").await?;
            wait_for_pool(&context, "holder pinned", |p| p.active == 1 && p.idle == 0).await?;

            // Password is fine, but no server connection frees up: login can't finish in time.
            // (query_wait_timeout is unset, so only client_login_timeout can end the wait.)
            let started = Instant::now();
            let message = connect_err(&context.gateway.connection_string()).await?;
            ensure!(
                message == "client_login_timeout: login not completed in time",
                "{message}"
            );
            ensure!(
                started.elapsed() >= Duration::from_secs(1),
                "fired early: {:?}",
                started.elapsed()
            );

            // Recovery: the gateway forgot the abandoned waiter, and the pool still works.
            wait_until(
                "waiter gone",
                || admin::client_states(&context.gateway),
                |s| s.len() == 1,
            )
            .await?;
            let state = wait_for_pool(&context, "no waiters", |p| p.waiting == 0).await?;
            ensure!(state.active == 1 && state.wait_timeouts == 0, "{state:?}");
            holder.close().await;
            wait_for_pool(&context, "released", |p| p.active == 0 && p.idle == 1).await?;
            let next = GatewayClient::connect(&context).await?;
            ensure!(next.pid("next").await? == pid);
            next.close().await;
            Ok(())
        },
    )
    .await
}
