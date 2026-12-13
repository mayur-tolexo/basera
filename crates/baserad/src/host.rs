use basera_platform::HostReport;

/// Probes this host with the backend for the OS we were built for.
pub fn report() -> HostReport {
    #[cfg(target_os = "linux")]
    {
        basera_linux::probe::host_report()
    }
    #[cfg(not(target_os = "linux"))]
    {
        basera_platform::stub::host_report()
    }
}

/// One accelerator class, as `basera doctor --accelerators` checks it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct AcceleratorCheck {
    pub class: String,
    /// Whether the daemon hands these devices out (`[accelerators] enabled`).
    pub enabled: bool,
    pub devices: Vec<basera_platform::Device>,
    /// The driver version checked: the host's, or the one asked about.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub driver: Option<String>,
    /// Why the driver version couldn't be read, or the devices found.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub runsc: Vec<RunscCheck>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct RunscCheck {
    pub runsc: std::path::PathBuf,
    /// `None` when it drives the devices, else why not.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,
}

impl AcceleratorCheck {
    /// Devices are found and no runsc checked drives them.
    pub fn stranded(&self) -> bool {
        !self.devices.is_empty() && self.runsc.iter().all(|r| r.refused.is_some())
    }
}

/// Each accelerator class this host has: its devices, and whether each runsc drives them
/// under the host's driver. `runsc` checks a target runsc instead of the configured ones, and
/// `driver` a target driver version instead of the host's, as before an upgrade (RFC-0007 F7).
pub fn accelerators(
    config: &crate::config::Config,
    runsc: Option<std::path::PathBuf>,
    driver: Option<String>,
) -> Vec<AcceleratorCheck> {
    let releases = match runsc {
        Some(r) => vec![r],
        None => crate::bootstrap::runsc_releases(config),
    };
    crate::bootstrap::accelerator_drivers(config)
        .into_iter()
        .map(|d| {
            let (devices, mut error) = match d.discover() {
                Ok(devices) => (devices, None),
                Err(e) => (Vec::new(), Some(e)),
            };
            let version = match driver.clone() {
                Some(v) => Some(v),
                None => match d.driver_version() {
                    Ok(v) => Some(v),
                    Err(e) => {
                        error.get_or_insert(e);
                        None
                    }
                },
            };
            let runsc = releases
                .iter()
                .map(|r| RunscCheck {
                    runsc: r.clone(),
                    refused: match &version {
                        Some(v) => d.supports(r, v).err(),
                        None => Some("no driver version to check".into()),
                    },
                })
                .collect();
            AcceleratorCheck {
                class: d.class().to_owned(),
                enabled: config.accelerators.enabled,
                devices,
                driver: version,
                error,
                runsc,
            }
        })
        .collect()
}
