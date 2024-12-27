use super::*;

#[derive(Deserialize,Serialize)]
pub struct Stamp(u64);

#[derive(Deserialize,Serialize)]
pub struct Envelope<P> {
    pub stamp:Stamp,
    pub sender:u32, // X
    pub payload:P
}

impl<P> Envelope<P> {
    pub fn payload(&self)->&P {
	&self.payload
    }
}
