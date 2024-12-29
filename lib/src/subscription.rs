use super::*;

pub struct Subscription<C:Channel> {
    channel:PhantomData<C>,
}

pub struct Frame<M> {
    index:usize,
    serial:u64,
    meta:M,
    buf:MapBuf,
    use_before:Instant
}

pub enum ReceptionOutcome<C:Channel> {
    Nothing,
    Closed,
    NewFrame(Frame<C::Meta>),
    Response(Envelope<C::Response,ConnectionId>),
}

// A frame must be used before the broadcaster wants
// to re-use it, otherwise the contents will not reflect
// the sequence.
// Once 

pub enum FrameUsageOutcome {
    /// You've replaced the frame in time
    Good,

    /// You were too slow
    TimedOut
}

impl<C> Subscription<C>
where C:Channel
{
    pub fn open<P:AsRef<Path>>(path:P)->Result<Self> {
	todo!()
    }

    /// Receive notifications from the broadcaster.  This is how new
    /// frames and responses are received.  This is non-blocking.
    /// Use eta_to_next() to figure out how much you should wait
    /// before calling this function again.
    pub fn receive(&mut self)->Result<ReceptionOutcome<C>> {
	todo!()
    }

    /// Return a file descriptor that you can poll (EPOLLIN)
    /// to see if new stuff is available.
    pub fn poll_fd(&self)->RawFd {
	todo!()
    }

    /// When is the next frame expected?
    pub fn eta_to_next(&self)->Option<Instant> {
	todo!()
    }

    /// Send a command to the broadcaster.  This is non-blocking.
    pub fn command(&mut self,cmd:C::Command)->Result<Stamp> {
	todo!()
    }

    /// You must call this when you're done with a frame.
    pub fn put(&mut self,frame:Frame<C::Meta>)->Result<FrameUsageOutcome> {
	todo!()
    }
}
