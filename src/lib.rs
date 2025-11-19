#![forbid(unsafe_code)]

use futures_util::Stream;
use futures_util::StreamExt;
use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant, sleep};
use ud::zbus::zvariant::{OwnedObjectPath, OwnedValue, Value};
use udisks2 as ud;

const IFACE_JOB: &str = "org.freedesktop.UDisks2.Job";
const IFACE_FILESYSTEM: &str = "org.freedesktop.UDisks2.Filesystem";
const IFACE_PARTITION: &str = "org.freedesktop.UDisks2.Partition";
const IFACE_BLOCK: &str = "org.freedesktop.UDisks2.Block";

/// Runtime configuration for timeouts/polling and progress channel sizing.
#[derive(Clone, Debug)]
pub struct UdisksConfig {
    pub job_detection_timeout: Duration,
    pub job_poll_interval: Duration,
    pub device_settle_timeout: Duration,
    pub device_settle_poll: Duration,
    pub job_watch_timeout: Duration,
    pub progress_threshold: f64,
    pub progress_poll_interval: Duration,
    pub channel_buffer_size: usize,
}

impl Default for UdisksConfig {
    fn default() -> Self {
        Self {
            job_detection_timeout: Duration::from_secs(15),
            job_poll_interval: Duration::from_millis(100),
            device_settle_timeout: Duration::from_secs(10),
            device_settle_poll: Duration::from_millis(100),
            job_watch_timeout: Duration::from_secs(60 * 30),
            progress_threshold: 0.001,
            progress_poll_interval: Duration::from_millis(200),
            channel_buffer_size: 32,
        }
    }
}

/// Error type for this crate, wrapping UDisks errors and adding domain errors
/// for clearer diagnostics.
#[derive(Debug)]
pub enum Error {
    Udisks(ud::Error),
    NotAPartition(String),
    IsPartition(String),
    DestructiveNotAllowed,
    DeviceNotFound(String),
    TimedOut(String),
    InvalidObjectPath(String),
    JobFailed(String),
}

impl core::fmt::Display for Error {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Error::Udisks(e) => write!(f, "udisks error: {e}"),
            Error::NotAPartition(p) => write!(f, "object is not a partition: {p}"),
            Error::IsPartition(p) => write!(f, "operation requires whole disk, got partition: {p}"),
            Error::DestructiveNotAllowed => write!(f, "destructive operation not allowed"),
            Error::DeviceNotFound(p) => write!(f, "object not found: {p}"),
            Error::TimedOut(msg) => write!(f, "timed out: {msg}"),
            Error::InvalidObjectPath(p) => write!(f, "invalid object path: {p}"),
            Error::JobFailed(msg) => write!(f, "job failed: {msg}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Udisks(e) => Some(e),
            _ => None,
        }
    }
}

impl From<ud::Error> for Error {
    fn from(e: ud::Error) -> Self {
        Error::Udisks(e)
    }
}

impl From<ud::zbus::fdo::Error> for Error {
    fn from(e: ud::zbus::fdo::Error) -> Self {
        // udisks2::Error implements From<fdo::Error>
        Error::Udisks(e.into())
    }
}

impl From<ud::zbus::Error> for Error {
    fn from(e: ud::zbus::Error) -> Self {
        Error::Udisks(e.into())
    }
}

impl From<ud::zbus::zvariant::Error> for Error {
    fn from(e: ud::zbus::zvariant::Error) -> Self {
        Error::Udisks(e.into())
    }
}

impl From<core::convert::Infallible> for Error {
    fn from(_: core::convert::Infallible) -> Self {
        // Client::object(OwnedObjectPath) is infallible by construction.
        // This path is unreachable.
        unreachable!("Infallible error from Client::object")
    }
}

/// Convenience result alias used by this crate.
pub type UResult<T> = Result<T, Error>;

/// Description of a block device.
#[derive(Clone, Debug)]
pub struct Device {
    pub dev_path: String,
    pub object_path: String,
    pub is_mounted: bool,
    pub is_partition: bool,
    pub size_bytes: Option<u64>,
    pub fs_type: Option<String>,
    pub label: Option<String>,
    pub is_removable: bool,
    pub is_optical: bool,
    pub vendor_model: Option<String>,
}

/// Filesystem kind.
#[derive(Clone, Debug)]
pub enum Fs {
    Ext4,
    Vfat,
    Exfat,
    Ntfs,
    Xfs,
    Btrfs,
}

impl Fs {
    pub fn as_str(&self) -> &'static str {
        match self {
            Fs::Ext4 => "ext4",
            Fs::Vfat => "vfat",
            Fs::Exfat => "exfat",
            Fs::Ntfs => "ntfs",
            Fs::Xfs => "xfs",
            Fs::Btrfs => "btrfs",
        }
    }
}

/// Per‑filesystem format options.
#[derive(Clone, Debug)]
pub enum FormatOptions {
    Ext4 {
        label: Option<String>,
        block_size: Option<u64>,
        quick: bool,
    },
    Vfat {
        label: Option<String>,
        sectors_per_cluster: Option<u64>,
        quick: bool,
    },
    Exfat {
        label: Option<String>,
        cluster_size: Option<u64>,
        quick: bool,
    },
    Ntfs {
        label: Option<String>,
        cluster_size: Option<u64>,
        quick: bool,
    },
    Xfs {
        label: Option<String>,
        block_size: Option<u64>,
        quick: bool,
    },
    Btrfs {
        label: Option<String>,
        nodesize: Option<u64>,
        quick: bool,
    },
}

impl FormatOptions {
    pub fn fs(&self) -> Fs {
        match self {
            FormatOptions::Ext4 { .. } => Fs::Ext4,
            FormatOptions::Vfat { .. } => Fs::Vfat,
            FormatOptions::Exfat { .. } => Fs::Exfat,
            FormatOptions::Ntfs { .. } => Fs::Ntfs,
            FormatOptions::Xfs { .. } => Fs::Xfs,
            FormatOptions::Btrfs { .. } => Fs::Btrfs,
        }
    }

    pub fn to_dbus_opts<'a>(&'a self) -> HashMap<&'static str, Value<'a>> {
        let mut m: HashMap<&'static str, Value<'a>> = HashMap::new();
        match self {
            FormatOptions::Ext4 {
                label,
                block_size,
                quick,
            } => {
                if let Some(lbl) = label {
                    m.insert("label", Value::from(lbl.as_str()));
                }
                if let Some(bs) = block_size {
                    m.insert("block-size", Value::from(*bs));
                }
                if *quick {
                    m.insert("no-verify", Value::from(true));
                }
            }
            FormatOptions::Vfat {
                label,
                sectors_per_cluster,
                quick,
            } => {
                if let Some(lbl) = label {
                    m.insert("label", Value::from(lbl.as_str()));
                }
                if let Some(spc) = sectors_per_cluster {
                    m.insert("sectors-per-cluster", Value::from(*spc));
                }
                if *quick {
                    m.insert("no-verify", Value::from(true));
                }
            }
            FormatOptions::Exfat {
                label,
                cluster_size,
                quick,
            } => {
                if let Some(lbl) = label {
                    m.insert("label", Value::from(lbl.as_str()));
                }
                if let Some(cs) = cluster_size {
                    m.insert("cluster-size", Value::from(*cs));
                }
                if *quick {
                    m.insert("no-verify", Value::from(true));
                }
            }
            FormatOptions::Ntfs {
                label,
                cluster_size,
                quick,
            } => {
                if let Some(lbl) = label {
                    m.insert("label", Value::from(lbl.as_str()));
                }
                if let Some(cs) = cluster_size {
                    m.insert("cluster-size", Value::from(*cs));
                }
                if *quick {
                    m.insert("no-verify", Value::from(true));
                }
            }
            FormatOptions::Xfs {
                label,
                block_size,
                quick,
            } => {
                if let Some(lbl) = label {
                    m.insert("label", Value::from(lbl.as_str()));
                }
                if let Some(bs) = block_size {
                    m.insert("block-size", Value::from(*bs));
                }
                if *quick {
                    m.insert("no-verify", Value::from(true));
                }
            }
            FormatOptions::Btrfs {
                label,
                nodesize,
                quick,
            } => {
                if let Some(lbl) = label {
                    m.insert("label", Value::from(lbl.as_str()));
                }
                if let Some(ns) = nodesize {
                    m.insert("nodesize", Value::from(*ns));
                }
                if *quick {
                    m.insert("no-verify", Value::from(true));
                }
            }
        }
        // Non-blocking to ensure a Job object.
        m.insert("no-block", Value::from(true));
        m
    }
}

/// Partition table scheme for whole‑disk formatting.
#[derive(Clone, Copy, Debug)]
pub enum PartitionTable {
    Gpt,
    Dos,
}

impl PartitionTable {
    pub fn as_str(&self) -> &'static str {
        match self {
            PartitionTable::Gpt => "gpt",
            PartitionTable::Dos => "dos",
        }
    }
}

/// Events emitted while tracking a UDisks job.
#[derive(Debug)]
pub enum JobEvent {
    Percent(f64),
    RateBytesPerSec(u64),
    Completed(UResult<()>),
}

/// Handle to a running UDisks job (progress stream + cancel).
pub struct JobHandle {
    client: ud::Client,
    job_path: OwnedObjectPath,
    watch_timeout: Duration,
    progress_poll: Duration,
    progress_threshold: f64,
    channel_buf: usize,
}

impl JobHandle {
    pub fn path(&self) -> &str {
        self.job_path.as_str()
    }

    pub fn watch(self) -> JobStream {
        let (tx, rx) = mpsc::channel(self.channel_buf);
        let client = self.client.clone();
        let job_path = self.job_path.clone();
        let watch_timeout = self.watch_timeout;
        let progress_poll = self.progress_poll;
        let progress_threshold = self.progress_threshold;
        let handle = tokio::spawn(async move {
            let _ = track_job_progress(
                &client,
                job_path,
                tx,
                watch_timeout,
                progress_poll,
                progress_threshold,
            )
            .await;
        });
        JobStream {
            rx,
            _abort_handle: handle.abort_handle(),
        }
    }

    pub async fn cancel(&self) -> UResult<()> {
        let obj = self.client.object(self.job_path.clone())?;
        let job = obj.job().await?;
        job.cancel(HashMap::new()).await.map_err(Error::from)
    }
}

/// Stream of [`JobEvent`]s.
pub struct JobStream {
    rx: mpsc::Receiver<JobEvent>,
    _abort_handle: tokio::task::AbortHandle,
}

impl Stream for JobStream {
    type Item = JobEvent;

    fn poll_next(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match Pin::new(&mut this.rx).poll_recv(cx) {
            Poll::Ready(v) => Poll::Ready(v),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// High‑level UDisks2 client built on top of `udisks2::Client`.
#[derive(Clone)]
pub struct Udisks {
    client: ud::Client,
    cfg: UdisksConfig,
}

impl Udisks {
    /// Connect to the system bus and ensure UDisks2 is reachable.
    pub async fn connect_system() -> UResult<Self> {
        let client = ud::Client::new().await?;
        Ok(Self {
            client,
            cfg: UdisksConfig::default(),
        })
    }

    /// Connect with a custom configuration.
    pub async fn connect_system_with(cfg: UdisksConfig) -> UResult<Self> {
        let client = ud::Client::new().await?;
        Ok(Self { client, cfg })
    }

    /// List devices with basic metadata.
    pub async fn list_devices(&self) -> UResult<Vec<Device>> {
        let om = self.client.object_manager();
        let objects = om.get_managed_objects().await?;

        let mut out = Vec::new();

        for (path, ifaces) in objects {
            if !ifaces.contains_key(IFACE_BLOCK) {
                continue;
            }

            let obj = match self.client.object(path.clone()) {
                Ok(o) => o,
                Err(_) => continue,
            };

            let block = match obj.block().await {
                Ok(b) => b,
                Err(_) => continue,
            };

            let dev_bytes = match block.device().await {
                Ok(b) => b,
                Err(_) => continue,
            };

            let dev_path = {
                let bytes: Vec<u8> = dev_bytes.into_iter().take_while(|&b| b != 0).collect();
                String::from_utf8_lossy(&bytes).to_string()
            };

            let fs = block.id_type().await.unwrap_or_default();
            let lbl = block.id_label().await.unwrap_or_default();
            let size_bytes = block.size().await.ok();
            let drive_path = block.drive().await.ok();

            let (is_removable, is_optical, vendor_model) = if let Some(dp) = drive_path {
                if dp.as_str() == "/" {
                    (false, false, None)
                } else {
                    let drive_obj = self.client.object(dp.clone())?;
                    match drive_obj.drive().await {
                        Ok(d) => {
                            let removable = d.removable().await.unwrap_or(false);
                            let optical = d.optical().await.unwrap_or(false);
                            let vendor = d.vendor().await.unwrap_or_default();
                            let model = d.model().await.unwrap_or_default();
                            let vm = format!("{} {}", vendor.trim(), model.trim())
                                .trim()
                                .to_string();
                            let vm_opt = if vm.is_empty() { None } else { Some(vm) };
                            (removable, optical, vm_opt)
                        }
                        Err(_) => (false, false, None),
                    }
                }
            } else {
                (false, false, None)
            };

            let is_partition = ifaces.contains_key(IFACE_PARTITION);
            let is_mounted = match obj.filesystem().await {
                Ok(fs_iface) => fs_iface
                    .mount_points()
                    .await
                    .map(|mps| !mps.is_empty())
                    .unwrap_or(false),
                Err(_) => false,
            };

            out.push(Device {
                dev_path,
                object_path: path.to_string(),
                is_mounted,
                is_partition,
                size_bytes,
                fs_type: if fs.is_empty() { None } else { Some(fs) },
                label: if lbl.is_empty() { None } else { Some(lbl) },
                is_removable,
                is_optical,
                vendor_model,
            });
        }

        Ok(out)
    }

    /// Check if an object is a partition.
    pub async fn is_partition(&self, obj_path: &str) -> UResult<bool> {
        let om = self.client.object_manager();
        let objects = om.get_managed_objects().await?;

        for (path, ifaces) in objects {
            if path.as_str() == obj_path {
                return Ok(ifaces.contains_key(IFACE_PARTITION));
            }
        }

        Err(Error::DeviceNotFound(obj_path.to_string()))
    }

    /// Unmount a filesystem (idempotent; treats NotMounted / missing FS as success).
    pub async fn unmount(&self, obj_path: &str) -> UResult<()> {
        self.unmount_with_opts(obj_path, false).await
    }

    async fn unmount_with_opts(&self, obj_path: &str, force: bool) -> UResult<()> {
        let oop = OwnedObjectPath::try_from(obj_path)
            .map_err(|_| Error::InvalidObjectPath(obj_path.to_string()))?;
        let obj = self.client.object(oop)?;

        let fs = match obj.filesystem().await {
            Ok(fs) => fs,
            Err(ud::Error::Zbus(ud::zbus::Error::InterfaceNotFound)) => {
                return Ok(());
            }
            Err(e) => return Err(Error::from(e)),
        };

        let mut opts: HashMap<&str, Value<'static>> = HashMap::new();
        if force {
            opts.insert("force", Value::from(true));
        }

        match fs.unmount(opts).await {
            Ok(()) => Ok(()),
            Err(ud::Error::NotMounted) => Ok(()),
            Err(e) => Err(Error::from(e)),
        }
    }

    async fn unmount_children(&self, disk_obj_path: &str) -> UResult<()> {
        let om = self.client.object_manager();
        let objects = om.get_managed_objects().await?;

        for (path, ifaces) in objects {
            if !ifaces.contains_key(IFACE_PARTITION) || !ifaces.contains_key(IFACE_FILESYSTEM) {
                continue;
            }
            let part_path = path.to_string();
            let obj = match self.client.object(path) {
                Ok(o) => o,
                Err(_) => continue,
            };
            let partition = match obj.partition().await {
                Ok(p) => p,
                Err(_) => continue,
            };
            let table_path = match partition.table().await {
                Ok(t) => t,
                Err(_) => continue,
            };
            if table_path.as_str() != disk_obj_path {
                continue;
            }
            self.unmount_with_opts(part_path.as_str(), true).await?
        }
        Ok(())
    }

    async fn wait_for_partition_table(&self, disk_obj_path: &str) -> UResult<()> {
        self.wait_for_interface(disk_obj_path, "org.freedesktop.UDisks2.PartitionTable")
            .await
    }

    async fn wait_for_partition(&self, part_obj_path: &str) -> UResult<()> {
        self.wait_for_interface(part_obj_path, IFACE_PARTITION)
            .await
    }

    async fn wait_for_interface(&self, obj_path: &str, iface: &str) -> UResult<()> {
        let om = self.client.object_manager();
        let deadline = Instant::now() + self.cfg.device_settle_timeout;
        loop {
            let objects = om.get_managed_objects().await?;
            let mut found = false;
            for (path, ifaces) in &objects {
                if path.as_str() == obj_path {
                    found = ifaces.contains_key(iface);
                    break;
                }
            }
            if found {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Error::TimedOut(format!(
                    "waiting for interface '{}' on '{}'",
                    iface, obj_path
                )));
            }
            sleep(self.cfg.device_settle_poll).await;
        }
    }

    async fn collect_jobs_for_target(&self, target_obj_path: &str) -> UResult<Vec<String>> {
        let om = self.client.object_manager();
        let objects = om.get_managed_objects().await?;

        let mut jobs = Vec::new();
        for (path, ifaces) in objects {
            let Some(job_iface) = ifaces.get(IFACE_JOB) else {
                continue;
            };
            let Some(v) = job_iface.get("Objects") else {
                continue;
            };
            let v_cloned: OwnedValue = v.clone();
            let Ok(objs) = <Vec<OwnedObjectPath>>::try_from(v_cloned) else {
                continue;
            };
            if objs.iter().any(|p| p.as_str() == target_obj_path) {
                jobs.push(path.to_string());
            }
        }
        Ok(jobs)
    }

    async fn wait_for_new_job(
        &self,
        target_obj_path: &str,
        existing: &[String],
    ) -> UResult<String> {
        let known: HashSet<String> = existing.iter().cloned().collect();
        let deadline = Instant::now() + self.cfg.job_detection_timeout;
        loop {
            let current = self.collect_jobs_for_target(target_obj_path).await?;
            for job in &current {
                if !known.contains(job) {
                    return Ok(job.clone());
                }
            }
            if Instant::now() >= deadline {
                return Err(Error::TimedOut(format!(
                    "no new job appeared for target '{}'",
                    target_obj_path
                )));
            }
            sleep(self.cfg.job_poll_interval).await;
        }
    }

    /// Format an existing partition and return a non‑blocking `JobHandle`.
    pub async fn format_partition(
        &self,
        obj_path: &str,
        opts: &FormatOptions,
    ) -> UResult<JobHandle> {
        if !self.is_partition(obj_path).await? {
            return Err(Error::NotAPartition(obj_path.to_string()));
        }

        self.unmount_with_opts(obj_path, true).await?;

        let oop = OwnedObjectPath::try_from(obj_path)
            .map_err(|_| Error::InvalidObjectPath(obj_path.to_string()))?;
        let obj = self.client.object(oop)?;
        let block = obj.block().await?;

        let fs_id = opts.fs().as_str().to_string();
        let args = opts.to_dbus_opts();
        let existing_jobs = self.collect_jobs_for_target(obj_path).await?;

        block.format(&fs_id, args).await?;

        let job_path_str = self.wait_for_new_job(obj_path, &existing_jobs).await?;
        let job_path = OwnedObjectPath::try_from(job_path_str.as_str())
            .map_err(|_| Error::InvalidObjectPath(job_path_str.clone()))?;

        Ok(JobHandle {
            client: self.client.clone(),
            job_path,
            watch_timeout: self.cfg.job_watch_timeout,
            progress_poll: self.cfg.progress_poll_interval,
            progress_threshold: self.cfg.progress_threshold,
            channel_buf: self.cfg.channel_buffer_size,
        })
    }

    /// Create a partition table, full‑disk partition, and format it.
    pub async fn format_block_device_with_table(
        &self,
        obj_path: &str,
        table: PartitionTable,
        opts: &FormatOptions,
        allow_destructive: bool,
    ) -> UResult<(String, JobHandle)> {
        if !allow_destructive {
            return Err(Error::DestructiveNotAllowed);
        }
        if self.is_partition(obj_path).await? {
            return Err(Error::IsPartition(obj_path.to_string()));
        }

        let _ = self.unmount_with_opts(obj_path, true).await;
        self.unmount_children(obj_path).await?;

        let oop = OwnedObjectPath::try_from(obj_path)
            .map_err(|_| Error::InvalidObjectPath(obj_path.to_string()))?;
        let obj = self.client.object(oop)?;
        let block = obj.block().await?;

        let table_str = table.as_str();
        let mut table_opts: HashMap<&str, Value<'static>> = HashMap::new();
        table_opts.insert("no-block", Value::from(false));

        block.format(table_str, table_opts).await?;

        self.wait_for_partition_table(obj_path).await?;

        let oop = OwnedObjectPath::try_from(obj_path)
            .map_err(|_| Error::InvalidObjectPath(obj_path.to_string()))?;
        let obj = self.client.object(oop)?;
        let pt = obj.partition_table().await?;

        let part_opts: HashMap<&str, Value<'static>> = HashMap::new();
        let new_partition_path = pt.create_partition(0u64, 0u64, "", "", part_opts).await?;

        let new_path_str = new_partition_path.to_string();
        self.wait_for_partition(&new_path_str).await?;

        let handle = self.format_partition(&new_path_str, opts).await?;
        Ok((new_path_str, handle))
    }

    /// Request cancellation of a UDisks job by object path.
    pub async fn cancel_job(&self, job_path: &str) -> UResult<()> {
        let oop = OwnedObjectPath::try_from(job_path)
            .map_err(|_| Error::InvalidObjectPath(job_path.to_string()))?;
        let obj = self.client.object(oop)?;
        let job = obj.job().await?;
        job.cancel(HashMap::new()).await.map_err(Error::from)
    }
}

#[allow(clippy::collapsible_if)]
async fn track_job_progress(
    client: &ud::Client,
    job_path: OwnedObjectPath,
    tx: mpsc::Sender<JobEvent>,
    watch_timeout: Duration,
    progress_poll: Duration,
    progress_threshold: f64,
) -> UResult<()> {
    let obj = match client.object(job_path.clone()) {
        Ok(o) => o,
        Err(_) => {
            let _ = tx
                .send(JobEvent::Completed(Err(Error::DeviceNotFound(
                    job_path.to_string(),
                ))))
                .await;
            return Ok(());
        }
    };
    let job = match obj.job().await {
        Ok(j) => j,
        Err(e) => {
            let _ = tx.send(JobEvent::Completed(Err(Error::from(e)))).await;
            return Ok(());
        }
    };

    let mut completed_stream = job.receive_completed().await.ok();

    let mut ticker = tokio::time::interval(progress_poll);
    let timeout = tokio::time::sleep(watch_timeout);
    tokio::pin!(timeout);

    let mut last_progress = -1.0;
    let mut final_result: UResult<()> = Ok(());
    let mut done = false;

    while !done {
        tokio::select! {
            _ = &mut timeout => {
                final_result = Err(Error::TimedOut(format!(
                    "job '{}' watch timeout",
                    job_path.as_str()
                )));
                done = true;
            }
            _ = ticker.tick() => {
                if let Ok(valid) = job.progress_valid().await {
                    if valid {
                        if let Ok(p) = job.progress().await {
                            if (p - last_progress).abs() > progress_threshold {
                                let _ = tx.send(JobEvent::Percent(p * 100.0)).await;
                                last_progress = p;
                            }
                        }
                        if let Ok(rate) = job.rate().await {
                            if rate > 0 {
                                let _ = tx.send(JobEvent::RateBytesPerSec(rate)).await;
                            }
                        }
                    }
                }
            }
            sig = async {
                if let Some(ref mut s) = completed_stream {
                    s.next().await
                } else {
                    None
                }
            } => {
                done = true;
                match sig {
                    Some(signal) => {
                        match signal.args() {
                            Ok(args) => {
                                if args.success {
                                    final_result = Ok(());
                                } else {
                                    final_result = Err(Error::JobFailed(args.message.to_string()));
                                }
                            }
                            Err(_) => {
                                final_result = Err(Error::Udisks(ud::Error::Failed));
                            }
                        }
                    }
                    None => {
                        final_result = Ok(());
                    }
                }
            }
        }
    }

    let _ = tx.send(JobEvent::Completed(final_result)).await;
    Ok(())
}
