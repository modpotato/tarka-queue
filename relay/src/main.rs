#![cfg_attr(windows, windows_subsystem = "windows")]

use std::{env, io, net::SocketAddrV4};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpSocket},
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let mut args = env::args().skip(1);
    let usage = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: tarka-relay <source-ip>:0 <destination-ip>:<port> (IPv4)",
        )
    };
    let source: SocketAddrV4 = args.next().and_then(|s| s.parse().ok()).ok_or_else(usage)?;
    let destination: SocketAddrV4 = args.next().and_then(|s| s.parse().ok()).ok_or_else(usage)?;
    if args.next().is_some() {
        return Err(usage());
    }

    let listener = TcpListener::bind("127.0.0.1:18787").await?;
    loop {
        let (mut client, _) = listener.accept().await?;
        tokio::spawn(async move {
            let socket = TcpSocket::new_v4()?;
            // Bind each connection to the requested local interface.
            socket.bind(source.into())?;
            let mut server = socket.connect(destination.into()).await?;
            copy_bidirectional(&mut client, &mut server).await
        });
    }
}
