use rabia_rs::{
    PeerId,
    runtime::{Cluster, serve},
};
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 3 {
        return Err("usage: rabia-server CLUSTER_FILE REPLICA_ID".into());
    }
    let cluster = Cluster::parse(&std::fs::read_to_string(&args[1])?)?;
    serve(cluster, PeerId(args[2].parse()?)).await?;
    Ok(())
}
