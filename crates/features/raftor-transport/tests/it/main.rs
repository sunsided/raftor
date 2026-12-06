//! Integration tests of the transport: framing, message encoding and pipelined calls over
//! TCP. The modules are `cfg(test)`, so their helpers may unwrap.

#[cfg(test)]
mod frame;
#[cfg(test)]
mod message;
#[cfg(test)]
mod tcp;
