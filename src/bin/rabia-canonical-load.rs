//! Native canonical experiment client; shared implementation with CI fixture.
fn main() -> std::io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    rabia_rs::v16_load::run(&args)
}
