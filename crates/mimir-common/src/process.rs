//! Process metrics collector based on procfs.
//!
//! Ported from github.com/grafana/mimir/pkg/util/process/collector.go

use std::path::{Path, PathBuf};
use std::sync::Arc;

use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;

pub const DEFAULT_PROC_MOUNT_POINT: &str = "/proc";
pub const ERR_UNSUPPORTED_COLLECTOR: &str = "unsupported platform";

pub struct ProcessCollector {
    pid: u32,
    proc_mount_point: PathBuf,
    curr_maps: Desc,
    max_maps: Desc,
}

impl ProcessCollector {
    pub fn new() -> Result<Self, String> {
        Self::new_with_proc(std::process::id(), Path::new(DEFAULT_PROC_MOUNT_POINT))
    }

    pub fn new_with_proc(pid: u32, proc_mount_point: &Path) -> Result<Self, String> {
        if !is_supported(proc_mount_point) {
            return Err(ERR_UNSUPPORTED_COLLECTOR.to_string());
        }
        let curr_maps = Desc::new(
            "process_memory_map_areas".to_string(),
            "Number of memory map areas allocated by the process.".to_string(),
            Vec::new(),
            std::collections::HashMap::new(),
        )
        .map_err(|e| e.to_string())?;
        let max_maps = Desc::new(
            "process_memory_map_areas_limit".to_string(),
            "Maximum number of memory map ares the process can allocate.".to_string(),
            Vec::new(),
            std::collections::HashMap::new(),
        )
        .map_err(|e| e.to_string())?;
        Ok(Self {
            pid,
            proc_mount_point: proc_mount_point.to_path_buf(),
            curr_maps,
            max_maps,
        })
    }

    pub fn process_maps_path(proc_path: &Path, pid: u32) -> PathBuf {
        proc_path.join(pid.to_string()).join("maps")
    }

    pub fn vm_maps_limit_path(proc_path: &Path) -> PathBuf {
        proc_path.join("sys").join("vm").join("max_map_count")
    }

    pub fn get_maps_count(&self) -> Result<f64, String> {
        let path = Self::process_maps_path(&self.proc_mount_point, self.pid);
        let data = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
        Ok(data.lines().count() as f64)
    }

    pub fn get_maps_count_limit(&self) -> Result<f64, String> {
        let path = Self::vm_maps_limit_path(&self.proc_mount_point);
        let data = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
        let trimmed = data.trim();
        let value = if let Some(hex) = trimmed.strip_prefix("0x") {
            i64::from_str_radix(hex, 16)
        } else {
            trimmed.parse::<i64>()
        }
        .map_err(|e| e.to_string())?;
        Ok(value as f64)
    }
}

fn is_supported(proc_path: &Path) -> bool {
    ProcessCollector::vm_maps_limit_path(proc_path).exists()
}

impl Collector for ProcessCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.curr_maps, &self.max_maps]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut out = Vec::new();
        if let Ok(value) = self.get_maps_count() {
            out.push(const_gauge(&self.curr_maps, value));
        }
        if let Ok(value) = self.get_maps_count_limit() {
            out.push(const_gauge(&self.max_maps, value));
        }
        out
    }
}

fn const_gauge(desc: &Desc, value: f64) -> MetricFamily {
    let mut gauge = prometheus::proto::Gauge::new();
    gauge.set_value(value);
    let mut metric = prometheus::proto::Metric::default();
    metric.set_gauge(gauge);
    let mut mf = MetricFamily::default();
    mf.set_name(desc.fq_name.clone());
    mf.set_help(desc.help.clone());
    mf.set_field_type(prometheus::proto::MetricType::GAUGE);
    mf.set_metric(vec![metric].into());
    mf
}

pub type SharedProcessCollector = Arc<ProcessCollector>;
