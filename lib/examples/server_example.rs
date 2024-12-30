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
	RawFd,
	OwnedFd
    }
};

use mapstream_lib::{
    sigint_detector::SigintDetector,
    protocol::Protocol,
    client::{
	Client,
	ReceptionOutcome
    },
    server::{
	self,
	Control,
	ControlCommand,
	ControlResponse,
	Server,
    }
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
    Hi,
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

    // Add server
    let (server,mut control) : (Server<MyProtocol>,Client<Control<MyProtocol>>)
	= Server::new("/tmp/mapstream.0")?;
    let server_handle = server::thread(server);

    loop {
	match control.receive()? {
	    ReceptionOutcome::Nothing => (),
	    ReceptionOutcome::Closed => {
		info!("Closed");
		break
	    },
	    ReceptionOutcome::Something(msg) => {
		info!("Got: {:#?}",msg);
		match msg {
		    ControlCommand::Incoming { from,payload } => {
			match payload {
			    MyCommand::Hello => {
				control.send(&ControlResponse::SendTo {
				    to:from,
				    payload:MyResponse::Hi
				})?;
			    },
			    _ => ()
			}
		    },
		    _ => ()
		}
	    }
	}
	std::thread::sleep(Duration::from_secs_f64(0.5));
	control.send(&ControlResponse::Broadcast(MyResponse::GotNewFrame))?;
    }
    
    let _ = server_handle.join();
    info!("Bye.");
    
    Ok(())
}

use nix::sys::socket as nss;

fn main_client(mut args:Arguments)->Result<()> {
    setup_logger();

    let socket_path : OsString = args.value_from_str("--socket")?;

    let mut cl : Client<MyProtocol> = Client::new(&socket_path)?;

    for i in 0.. {
	match cl.receive()? {
	    ReceptionOutcome::Nothing => (),
	    ReceptionOutcome::Closed => {
		info!("Closed");
		break;
	    },
	    ReceptionOutcome::Something(msg) => {
		info!("Got message: {:#?}",msg);
	    }
	}
	std::thread::sleep(std::time::Duration::from_secs_f64(0.1));
	if i % 7 == 0 {
	    cl.send(&MyCommand::Hello)?;
	}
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
