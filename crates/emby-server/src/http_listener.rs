//! Hyper may stop polling a response body while its TCP send buffer is full.
//! Wake a blocked write on the same signal that stops download readers.

use axum::serve::Listener;
use futures_util::future::BoxFuture;
use std::{
    io::{self, IoSlice},
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::watch,
};

pub(super) struct HttpListener {
    inner: TcpListener,
    shutdown: watch::Receiver<bool>,
}

impl HttpListener {
    pub(super) fn new(inner: TcpListener, shutdown: watch::Receiver<bool>) -> Self {
        Self { inner, shutdown }
    }
}

impl Listener for HttpListener {
    type Io = HttpIo<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let (socket, peer) = Listener::accept(&mut self.inner).await;
        (HttpIo::new(socket, self.shutdown.clone()), peer)
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.inner.local_addr()
    }
}

pub(super) struct HttpIo<T> {
    inner: T,
    shutdown: Option<BoxFuture<'static, ()>>,
}

impl<T> HttpIo<T> {
    fn new(inner: T, mut shutdown_rx: watch::Receiver<bool>) -> Self {
        let shutdown = Box::pin(async move {
            emby_core::concurrency::wait_for_shutdown(&mut shutdown_rx).await;
        });
        Self {
            inner,
            shutdown: Some(shutdown),
        }
    }

    // Let writable responses (including the restart acknowledgement) drain.
    // Never cancel a handler or race request reads against shutdown.
    fn write_result<U>(
        &mut self,
        cx: &mut Context<'_>,
        result: Poll<io::Result<U>>,
    ) -> Poll<io::Result<U>> {
        if result.is_pending()
            && self
                .shutdown
                .as_mut()
                .is_none_or(|stop| stop.as_mut().poll(cx).is_ready())
        {
            self.shutdown = None;
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "HTTP write blocked during shutdown",
            )));
        }
        result
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for HttpIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buffer)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for HttpIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write(cx, buffer);
        self.write_result(cx, result)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write_vectored(cx, buffers);
        self.write_result(cx, result)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_flush(cx);
        self.write_result(cx, result)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn shutdown_wakes_backpressured_writes_without_interrupting_request_reads()
    -> io::Result<()> {
        let (stop, shutdown) = watch::channel(false);
        let (socket, mut client) = tokio::io::duplex(1);
        let mut server = HttpIo::new(socket, shutdown);
        server.write_all(b"a").await?;
        {
            let write = server.write_all(b"b");
            tokio::pin!(write);
            assert!(futures_util::poll!(&mut write).is_pending());
            stop.send_replace(true);
            assert_eq!(
                write.await.unwrap_err().kind(),
                io::ErrorKind::ConnectionAborted
            );
        }
        assert_eq!(client.read_u8().await?, b'a');
        client.write_all(b"c").await?;
        assert_eq!(server.read_u8().await?, b'c');
        Ok(())
    }
}
