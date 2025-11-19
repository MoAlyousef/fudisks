use fudisks::Udisks;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ud = Udisks::connect_system().await?;
    let devs = ud.list_devices().await?;
    for d in devs {
        println!(
            "{}\n  obj: {}\n  part: {} mounted: {} fs: {:?} label: {:?} size: {:?}\n",
            d.dev_path,
            d.object_path,
            d.is_partition,
            d.is_mounted,
            d.fs_type,
            d.label,
            d.size_bytes
        );
    }
    Ok(())
}
