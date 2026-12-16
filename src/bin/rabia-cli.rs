use rabia_rs::{
    request::{BinaryOperation, Operation, Response},
    runtime::{submit, submit_binary},
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let usage = "usage: rabia-cli ADDR get|put|delete KEY [VALUE] or get-hex|put-hex|delete-hex HEX_KEY [HEX_VALUE]";
    let binary = match args.as_slice() {
        [addr, verb, key] if verb == "get-hex" => {
            Some((addr, BinaryOperation::Get { key: unhex(key)? }))
        }
        [addr, verb, key] if verb == "delete-hex" => {
            Some((addr, BinaryOperation::Delete { key: unhex(key)? }))
        }
        [addr, verb, key, value] if verb == "put-hex" => Some((
            addr,
            BinaryOperation::Put {
                key: unhex(key)?,
                value: unhex(value)?,
            },
        )),
        _ => None,
    };
    if let Some((addr, operation)) = binary {
        let reply = submit_binary(addr.parse()?, &[operation]).await?.remove(0);
        match reply.0 {
            Some(value) => {
                let mut output = String::with_capacity(value.len() * 2);
                use std::fmt::Write;
                for byte in value {
                    write!(output, "{byte:02x}")?;
                }
                println!("{output}");
            }
            None => println!("none"),
        }
        return Ok(());
    }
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

fn unhex(input: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let digits = input.as_bytes();
    let (pairs, remainder) = digits.as_chunks::<2>();
    if !remainder.is_empty() || !digits.iter().all(u8::is_ascii_hexdigit) {
        return Err("expected an even number of hexadecimal digits".into());
    }
    pairs
        .iter()
        .map(|pair| {
            let bytes = std::str::from_utf8(pair)?;
            Ok(u8::from_str_radix(bytes, 16)?)
        })
        .collect()
}
