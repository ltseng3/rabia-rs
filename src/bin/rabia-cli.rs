use rabia_rs::{
    request::{Operation, Request, RequestId, Response},
    runtime::call,
};
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<_> = std::env::args().collect();
    if a.len() < 6 {
        return Err("usage: rabia-cli ADDR CLIENT_ID SEQ get|put|delete KEY [VALUE]".into());
    }
    let key = a[5].parse()?;
    let operation = match (a[4].as_str(), a.len()) {
        ("get", 6) => Operation::Get { key },
        ("put", 7) => Operation::Put {
            key,
            value: a[6].parse()?,
        },
        ("delete", 6) => Operation::Delete { key },
        _ => return Err("invalid operation".into()),
    };
    let request = Request {
        id: RequestId {
            client: a[2].parse()?,
            sequence: a[3].parse()?,
        },
        operation,
    };
    match call(a[1].parse()?, request).await? {
        Response::Value(Some(v)) => println!("{v}"),
        Response::Value(None) => println!("none"),
        Response::IdConflict => println!("conflict"),
    }
    Ok(())
}
