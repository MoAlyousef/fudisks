use fudisks::{FormatOptions, JobEvent, PartitionTable, Udisks};
use futures_util::StreamExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::var("ALLOW_DESTRUCTIVE").ok().as_deref() != Some("1") {
        eprintln!("Refusing to run without ALLOW_DESTRUCTIVE=1");
        std::process::exit(2);
    }
    let obj = std::env::args()
        .nth(1)
        .expect("missing <udisks_object_path>");
    let scheme = std::env::args().nth(2).unwrap_or_else(|| "gpt".into());
    let table = match scheme.as_str() {
        "dos" | "mbr" => PartitionTable::Dos,
        _ => PartitionTable::Gpt,
    };

    let ud = Udisks::connect_system().await?;
    let opts = FormatOptions::Exfat {
        label: Some("USB".into()),
        cluster_size: None,
        quick: true,
    };

    let (part, handle) = ud
        .format_block_device_with_table(&obj, table, &opts, true)
        .await?;
    println!("new partition: {part}");
    let mut stream = handle.watch();
    while let Some(evt) = stream.next().await {
        match evt {
            JobEvent::Percent(p) => println!("{p:.1}%"),
            JobEvent::RateBytesPerSec(r) => println!("{r} B/s"),
            JobEvent::Completed(res) => match res {
                Ok(()) => break,
                Err(e) => {
                    eprintln!("error: {}", e);
                    return Err(e.into());
                }
            },
        }
    }
    Ok(())
}
