use fudisks::{FormatOptions, JobEvent, Udisks};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::var("ALLOW_DESTRUCTIVE").ok().as_deref() != Some("1") {
        eprintln!("Refusing to run without ALLOW_DESTRUCTIVE=1");
        std::process::exit(2);
    }
    let obj = std::env::args()
        .nth(1)
        .expect("missing <udisks_object_path>");

    let ud = Udisks::connect_system().await?;
    if !ud.is_partition(&obj).await? {
        return Err(format!("Object is not a partition: {}", obj).into());
    }

    // Example: quick exfat with label
    let opts = FormatOptions::Exfat {
        label: Some("USB".into()),
        cluster_size: None,
        quick: true,
    };
    let handle = ud.format_partition(&obj, &opts).await?;
    println!("job: {}", handle.path());

    let mut stream = handle.watch();
    use futures_util::StreamExt;
    while let Some(evt) = stream.next().await {
        match evt {
            JobEvent::Percent(p) => println!("progress: {:.1}%", p),
            JobEvent::RateBytesPerSec(bps) => println!("rate: {} B/s", bps),
            JobEvent::Completed(res) => match res {
                Ok(()) => {
                    println!("done");
                    break;
                }
                Err(e) => {
                    eprintln!("error: {}", e);
                    return Err(e.into());
                }
            },
        }
    }
    Ok(())
}
