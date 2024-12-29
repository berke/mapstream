#![allow(unused_imports)]

use anyhow::{
    bail,
    Error,
    Result
};
use serde::{
    Deserialize,
    Serialize
};
use pico_args::Arguments;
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
    ffi::OsString,
    time::Duration,
    os::fd::{
	AsFd,
	AsRawFd,
	RawFd
    }
};

use mapstream_lib::{
    sigint_detector::SigintDetector,
    protocol::Protocol,
    client::{
	Client,
	ReceptionOutcome
    },
    server::Server,
};

const TIMEOUT_MS : u64 = 100;

#[derive(Debug,Deserialize,Serialize)]
pub enum MyCommand {
    Hello,
    GetGain,
    SetGain(f32),
}

#[derive(Debug,Deserialize,Serialize)]
pub enum MyResponse {
    GotNewFrame,
    Gain(f32)
}

#[derive(Debug)]
pub struct MyProtocol;

impl Protocol for MyProtocol {
    type Command = MyCommand;
    type Response = MyResponse;
}

#[repr(u64)]
enum Token {
    Server,
    Timer
}

impl TryFrom<u64> for Token {
    type Error = Error;
    fn try_from(x:u64)->Result<Self> {
	if x == Self::Server as u64 {
	    Ok(Self::Server)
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

const FRAME_DELTA_T_MS : u64 = 500;

fn main_server()->Result<()> {
    setup_logger();
    
    let mut epfd = nse::Epoll::new(EpollCreateFlags::empty())?;

    // Add timer
    let tfd = nst::TimerFd::new(ClockId::CLOCK_MONOTONIC,TimerFlags::empty())?;
    tfd.set(
	Expiration::Interval(
	    Duration::from_millis(FRAME_DELTA_T_MS).into()),
	TimerSetTimeFlags::empty())?;
    let mut ev = EpollEvent::new(EpollFlags::EPOLLIN,Token::Timer as u64);
    epfd.add(&tfd,ev)?;

    // Add server
    let mut server : Server<MyProtocol> = Server::new("/tmp/mapstream.0")?;
    let fd = server.poll_fd();
    let mut ev = EpollEvent::new(EpollFlags::EPOLLIN,Token::Server as u64);
    epfd.add(&fd,ev)?;

    // Run

    let sd = SigintDetector::new();

    let timeout : PollTimeout = Duration::from_millis(TIMEOUT_MS).try_into()?;
    let mut events = [EpollEvent::empty();32];
    let mut server_events = Vec::new();
    'outer: while !sd.interrupted() {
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
		    Token::Server => {
			server_events.clear();
			server.handle(&mut server_events)?;
			for se in server_events.drain(..) {
			    info!("{:?}",se);
			}
			// match bcast.service()? {
			//     BroadcastOutcome::Continue => (),
			//     BroadcastOutcome::Quit => {
			// 	warn!("Quit requested");
			// 	break 'outer;
			//     },
			//     BroadcastOutcome::Command(env) => {
			// 	let cmd = env.payload();
			// 	info!("Received command: {:?}",cmd);
			// 	let resp =
			// 	    match cmd {
			// 		MyCommand::GetGain => {
			// 		    Some(MyResponse::Gain(gain))
			// 		},
			// 		&MyCommand::SetGain(g) => {
			// 		    gain = g;
			// 		    None
			// 		}
			// 	    };
			// 	if let Some(resp) = resp {
			// 	    bcast.respond(env,resp)?;
			// 	}
			//     }
			// }
		    },
		    Token::Timer => {
			tfd.wait()?;
			let msg = MyResponse::GotNewFrame;
			server.broadcast(&msg)?;
			// let m = width*height;
			// let mut buf = bcast.buffer(m)?;

			// let meta = MyMeta { serial,width,height };
			// serial += 1;

			// let mut p = buf.data_mut();
			// for i in 0..height {
			//     for j in 0..width {
			// 	p[0] = ((i + j) & 255) as u8;
			// 	p = &mut p[1..];
			//     }
			// }

			// bcast.publish_buffer(buf,meta);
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

use nix::sys::socket as nss;

fn main_client(mut args:Arguments)->Result<()> {
    setup_logger();

    let socket_path : OsString = args.value_from_str("--socket")?;

    let mut cl : Client<MyProtocol> = Client::new(&socket_path)?;

    cl.send(&MyCommand::Hello)?;

    loop {
	match cl.receive()? {
	    ReceptionOutcome::Nothing => (),
	    ReceptionOutcome::Closed => break,
	    ReceptionOutcome::Something(msg) => {
		info!("Got message: {:#?}",msg);
	    }
	}
	std::thread::sleep(std::time::Duration::from_secs_f64(0.1));
    }
    // let no_receive = args.contains("--no-receive");

    // let fd = nss::socket(
    // 	nss::AddressFamily::Unix,
    // 	nss::SockType::SeqPacket,
    // 	nss::SockFlag::empty(),
    // 	None)?;
    // let sun = nss::UnixAddr::new(socket_path.as_os_str())?;
    // nss::connect(fd.as_raw_fd(),&sun)?;

    // let msg = b"HI THERE WHAT'S UP";

    // for i in 0..50 {
    // 	println!("Sending {}",i);
    // 	nss::send(fd.as_raw_fd(),&msg[..],nss::MsgFlags::empty())?;
    // 	// std::thread::sleep(std::time::Duration::from_secs_f64(0.1));
    // }

    // if no_receive {
    // 	loop {
    // 	    std::thread::sleep(std::time::Duration::from_secs_f64(1.0));
    // 	}
    // }
    
    // let mut buf = vec![0;4096];
    // loop {
    // 	let m = nss::recv(fd.as_raw_fd(),&mut buf[..],nss::MsgFlags::empty())?;
    // 	if m == 0 {
    // 	    break;
    // 	}
    // 	println!("Recv: {:?}",&buf[0..m]);
    // }
	
    Ok(())
}

fn main()->Result<()> {
    let mut args = Arguments::from_env();
    match args.subcommand()?.as_ref().map(|u| u.as_str()) {
	Some("server") => main_server(),
	Some("client") => main_client(args),
	_ => bail!("Invalid subcommand")
    }
}
