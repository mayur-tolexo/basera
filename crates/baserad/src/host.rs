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
