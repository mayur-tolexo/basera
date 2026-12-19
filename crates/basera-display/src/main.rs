//! `basera-display`: an agent's display (RFC-0010). Pid 1 starts it inside the agent's sandbox,
//! already chrooted into the bundle with a private `/tmp` (`Spawn.root`). It runs Xtigervnc on
//! `:1` and answers the daemon's JSON lines on stdin with one reply line each on stdout.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

mod image;
mod keys;
mod serve;

#[cfg(target_os = "linux")]
mod linux;

use basera_api::display;
use std::path::PathBuf;

#[derive(Debug)]
struct Args {
    width: u32,
    height: u32,
    x_server: PathBuf,
}

fn parse(mut argv: impl Iterator<Item = String>) -> Result<Args, String> {
    let mut a = Args {
        width: display::DEFAULT_WIDTH,
        height: display::DEFAULT_HEIGHT,
        x_server: "/usr/bin/Xtigervnc".into(),
    };
    while let Some(flag) = argv.next() {
        let value = argv.next().ok_or(format!("{flag} needs a value"))?;
        let number = || value.parse::<u32>().map_err(|e| format!("{flag}: {e}"));
        match flag.as_str() {
            "--width" => a.width = number()?,
            "--height" => a.height = number()?,
            "--x-server" => a.x_server = value.into(),
            _ => return Err(format!("unknown flag {flag}")),
        }
    }
    Ok(a)
}

fn main() {
    let args = match parse(std::env::args().skip(1)) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("basera-display: {e}");
            std::process::exit(2);
        }
    };
    #[cfg(target_os = "linux")]
    std::process::exit(linux::run(args));
    #[cfg(not(target_os = "linux"))]
    {
        let _ = args;
        eprintln!("basera-display: displays need Linux");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn args(s: &str) -> Result<Args, String> {
        parse(s.split_whitespace().map(String::from))
    }

    #[test]
    fn flags_override_the_defaults() {
        let a = args("--width 800 --height 600 --x-server /x").unwrap();
        assert_eq!((a.width, a.height), (800, 600));
        assert_eq!(a.x_server, PathBuf::from("/x"));
        let d = args("").map(|a| (a.width, a.x_server));
        assert_eq!(d, Ok((1280, PathBuf::from("/usr/bin/Xtigervnc"))));
        assert!(args("--width").is_err());
        assert!(args("--width wide").is_err());
        assert!(args("--depth 8").is_err());
    }
}
