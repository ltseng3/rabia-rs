use rabia_rs::{
    request::{Operation, Response},
    runtime::submit,
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let usage = "usage: rabia-cli ADDR get|put|delete KEY [VALUE]";
    let (addr, operation) = match args.as_slice() {
        [addr, verb, key] if verb == "get" => (addr, Operation::Get { key: key.parse()? }),
        [addr, verb, key, value] if verb == "put" => (
            addr,
            Operation::Put {
                key: key.parse()?,
                value: value.parse()?,
            },
        ),
        [addr, verb, key] if verb == "delete" => (addr, Operation::Delete { key: key.parse()? }),
        _ => return Err(usage.into()),
    };
    match submit(addr.parse()?, operation).await? {
        Response::Value(Some(v)) => println!("{v}"),
        Response::Value(None) => println!("none"),
        Response::IdConflict => return Err("unexpected request ID conflict".into()),
    }
    Ok(())
}
