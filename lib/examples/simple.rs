#![allow(unused_imports)]

use anyhow::{
    bail,
    Error,
    Result
};
use pico_args::Arguments;
use serde::{
    Deserialize,
    Serialize
};
use log::{
    error,
    info,
    warn
};
use nix::poll::PollTimeout;
use nix::sys::epoll as nse;
use nix::sys::timerfd as nst;
use nse::{
    Epoll,
    EpollCreateFlags,
    EpollEvent,
    EpollFlags,
    EpollOp,
};
use nst::{
    TimerFd,
    ClockId,
    TimerFlags,
    TimerSetTimeFlags,
    Expiration
};
use std::{
    time::Duration,
    ffi::OsString,
    os::fd::{
	AsFd,
	AsRawFd,
	RawFd
    }
};

use mapstream_lib::{
    broadcast::{
	Broadcast,
	BroadcastOptions,
	BufferHandle,
	ChannelEventRaw
    },
    channel::Channel,
    client::ReceptionOutcome,
    subscription::Subscription,
    sigint_detector::SigintDetector
};

struct MyChannel;

#[derive(Debug,Deserialize,Serialize)]
pub struct MyMeta {
    pub serial:u64,
    pub width:usize,
    pub height:usize,
}

#[derive(Debug,Deserialize,Serialize)]
pub enum MyCommand {
    GetGain,
    SetGain(f32),
}

#[derive(Debug,Deserialize,Serialize)]
pub enum MyResponse {
    Gain(f32)
}

impl Channel for MyChannel {
    type Meta = MyMeta;
    type Command = MyCommand;
    type Response = MyResponse;
}

const TIMEOUT_MS : u64 = 100;
const FRAME_DELTA_T_MS : u64 = 300;

#[repr(u64)]
enum Token {
    Broadcast,
    Timer
}

impl TryFrom<u64> for Token {
    type Error = Error;
    fn try_from(x:u64)->Result<Self> {
	if x == Self::Broadcast as u64 {
	    Ok(Self::Broadcast)
	} else if x == Self::Timer as u64 {
	    Ok(Self::Timer)
	} else {
	    bail!("Invalid token {:016X}",x)
	}
    }
}

fn setup_logger() {
    env_logger::Builder::new()
	.filter_level(log::LevelFilter::Info)
	.parse_env("SIMPLE_LOG")
	// .format(|buf,rec| {
	//     use log::Level::*;
	//     let label =
	// 	match rec.level() {
	// 	    Trace => "TRC ",
	// 	    Debug => "DBG ",
	// 	    Info => "",
	// 	    Error => "Error: ",
	// 	    Warn => "Warning: ",
	// 	};
	//     writeln!(buf,"{}{}",label,rec.args())
	// })
	.init();
}

fn main_client(mut args:Arguments)->Result<()> {
    setup_logger();

    let path : OsString = args.value_from_str("--socket")?;
    let mut sub : Subscription<MyChannel> = Subscription::open(&path)?;

    let _stamp1 = sub.command(MyCommand::SetGain(12.34))?;
    let _stamp2 = sub.command(MyCommand::GetGain)?;

    loop {
	match sub.receive()? {
	    ReceptionOutcome::Nothing => (),
	    ReceptionOutcome::Closed => {
		info!("Channel closed");
		break;
	    },
	    ReceptionOutcome::Something(ce) => {
		match ce {
		    ChannelEventRaw::NewFrame(frame) => {
			// Frame { serial,meta,use_before,data }) => {
			let pixels : &[u8] = frame.data.slice();
			let mut spix = 0;
			for &p in pixels {
			    spix += p as u64;
			}
			info!("Frame serial: {}, sum: {}",frame.serial,spix);
			// Process frame
			sub.put(frame)?;
		    },
		    ChannelEventRaw::Response(env) => {
			info!("Response: {:#?}",env);
		    },
		}
	    },
	}
	if let Some(t) = sub.eta_to_next() {
	    let now = std::time::Instant::now();
	    let d = t.duration_since(now);
	    std::thread::sleep(d);
	}
    }
    Ok(())
}

fn main_server(mut args:Arguments)->Result<()> {
    setup_logger();
    
    let opts = BroadcastOptions::default();
    let path : OsString = args.value_from_str("--socket")?;
    let mut bcast : Broadcast<MyChannel> = Broadcast::new(&path,opts)?;

    // let epfd = nse::epoll_create()?;
    let epfd = nse::Epoll::new(EpollCreateFlags::empty())?;

    // Add timer
    let tfd = nst::TimerFd::new(ClockId::CLOCK_MONOTONIC,TimerFlags::empty())?;
    tfd.set(
	Expiration::Interval(
	    Duration::from_millis(FRAME_DELTA_T_MS).into()),
	TimerSetTimeFlags::empty())?;
    let ev = EpollEvent::new(EpollFlags::EPOLLIN,Token::Timer as u64);
    epfd.add(&tfd,ev)?;

    // Add broadcast
    let fd = bcast.poll_fd();
    let ev = EpollEvent::new(EpollFlags::EPOLLIN,Token::Broadcast as u64);
    epfd.add(fd,ev)?;

    // Run
    let width = 2048;
    let height = 1024;
    let mut gain = 0.0;
    let mut serial = 0;

    let sd = SigintDetector::new();

    let timeout : PollTimeout = Duration::from_millis(TIMEOUT_MS).try_into()?;
    let mut events = [EpollEvent::empty();32];
    let mut commands = Vec::new();
    while !sd.interrupted() {
	let n =
	    match epfd.wait(&mut events,timeout) {
		Ok(n) => Ok(n),
		Err(nix::Error::EAGAIN) |
		Err(nix::Error::EINTR) => Ok(0),
		Err(e) => Err(e)
	    }?;

	if n > 0 {
	    for event in events.iter().take(n) {
		let token : Token = event.data().try_into()?;
		match token {
		    Token::Broadcast => {
			info!("Broadcast");
			bcast.service(&mut commands)?;
			for env in commands.drain(..) {
			    let cmd = env.payload();
			    info!("Received command: {:?}",cmd);
			    let resp =
				match cmd {
				    MyCommand::GetGain => {
					Some(MyResponse::Gain(gain))
				    },
				    &MyCommand::SetGain(g) => {
					info!("Setting gain to {}",g);
					gain = g;
					None
				    }
				};
			    if let Some(resp) = resp {
				bcast.respond(env,resp)?;
			    }
			}
		    },
		    Token::Timer => {
			info!("Timer");
			tfd.wait()?;
			let m = width*height;
			let mut buf = bcast.buffer(m)?;

			let meta = MyMeta { serial,width,height };
			serial += 1;

			let mut p = buf.data_mut();
			for i in 0..height {
			    for j in 0..width {
				p[0] = ((i + j) & 255) as u8;
				p = &mut p[1..];
			    }
			}

			bcast.publish_buffer(buf,meta);
		    }
		}
		// self.wake_up_server |= srv_token == token;
		// self.wake_up_pax |= pax_token == Some(token);
	    }
	}
    }
    info!("Bye.");
    
    Ok(())
}

fn main()->Result<()> {
    let mut args = Arguments::from_env();
    match args.subcommand()?.as_ref().map(|u| u.as_str()) {
	Some("server") => main_server(args),
	Some("client") => main_client(args),
	_ => bail!("Invalid subcommand")
    }
}
