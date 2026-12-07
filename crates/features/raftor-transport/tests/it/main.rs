//! Integration tests of the transport: framing, message encoding, the handshake and
//! pipelined calls over TCP. The modules are `cfg(test)`, so their helpers may unwrap.

#[cfg(test)]
mod frame;
#[cfg(test)]
mod gateway;
#[cfg(test)]
mod handshake;
#[cfg(test)]
mod message;
#[cfg(test)]
mod security;
#[cfg(test)]
mod tcp;
