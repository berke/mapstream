use super::*;

use std::collections::HashMap;

pub struct Subscription<C:Channel> {
    client:Client<C>,
    stamp:u64,
    buffers:HashMap<PathBuf,MapBuf>
}

// pub enum ReceptionOutcome<C:Channel> {
//     Nothing,
//     Closed,
//     Event(ChannelEvent<C::Meta,C::Response>)
// }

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
	let client = Client::new(path)?;
	Ok(Self {
	    client,
	    stamp:0,
	    buffers:HashMap::new()
	})
    }

    /// Receive notifications from the broadcaster.  This is how new
    /// frames and responses are received.  This is non-blocking.
    /// Use eta_to_next() to figure out how much you should wait
    /// before calling this function again.
    pub fn receive(&mut self)->Result<ReceptionOutcome<
	    ChannelEventRaw<C::Meta,
			    C::Response,
			    MapBuf
			    >>> {
	match self.client.receive()? {
	    ReceptionOutcome::Nothing => Ok(ReceptionOutcome::Nothing),
	    ReceptionOutcome::Closed => Ok(ReceptionOutcome::Closed),
	    ReceptionOutcome::Something(ce) => {
		Ok(ReceptionOutcome::Something(
		    match ce {
			ChannelEvent::NewFrame(Frame { serial,meta,use_before,data:(path,size) }) => {
			    let data = self.get_map_buf(&path,size)?;
			    ChannelEventRaw::NewFrame(Frame { serial,meta,use_before,data })
			},
			ChannelEvent::Response(env) => ChannelEventRaw::Response(env)
		    }
		))
	    }
	}
    }

    fn get_map_buf(&mut self,path:&PathBuf,size:usize)->Result<MapBuf> {
	if let Some(buf) = self.buffers.remove(path) {
	    if buf.size() == size {
		return Ok(buf);
	    }
	}
	MapBuf::create(path,size)
    }

    /// Return a file descriptor that you can poll (EPOLLIN)
    /// to see if new stuff is available.
    pub fn poll_fd(&self)->&OwnedFd {
	self.client.poll_fd()
    }

    /// When is the next frame expected?
    pub fn eta_to_next(&self)->Option<Instant> {
	Some(
	    std::time::Instant::now() +
		std::time::Duration::from_secs_f64(0.1)
	)
    }

    /// Send a command to the broadcaster.  This is non-blocking.
    pub fn command(&mut self,cmd:C::Command)->Result<Stamp> {
	let stamp = Stamp(self.stamp);
	self.stamp += 1;
	let env = Envelope {
	    stamp,
	    sender:(),
	    payload:cmd
	};
	self.client.send(&env)?;
	Ok(stamp)
    }

    /// You must call this when you're done with a frame.
    pub fn put(&mut self,frame:Frame<C::Meta,MapBuf>)->Result<FrameUsageOutcome> {
	let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs_f64();
	let outcome = if now < frame.use_before {
	    FrameUsageOutcome::Good
	} else {
	    FrameUsageOutcome::TimedOut
	};
	self.buffers.insert(frame.data.path().clone(),
			    frame.data);
	Ok(outcome)
    }
}
