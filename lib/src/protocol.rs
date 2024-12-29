use super::*;

pub trait Protocol {
    type Command : Serialize + for<'de> Deserialize<'de>;
    type Response : Serialize + for<'de> Deserialize<'de>;
}
