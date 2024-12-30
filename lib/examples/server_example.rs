use anyhow::{
    bail,
    Result
};
use serde::{
    Deserialize,
    Serialize
};
use pico_args::Arguments;
use log::{
    info,
};
use std::{
    ffi::OsString,
    time::Duration,
};

use mapstream_lib::{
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

fn setup_logger() {
    env_logger::Builder::new()
	.filter_level(log::LevelFilter::Info)
	.parse_env("SIMPLE_LOG")
	.init();
}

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
