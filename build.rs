use std::env;
use std::process::Command;


// SIMS 4 EMBEDED PYTHON CONFIG
fn main() {
    if env::var("CARGO_CFG_TARGET_OS").unwrap() == "windows" {
        let out_dir = env::var("OUT_DIR").unwrap();

        let status = Command::new("C:\\Program Files (x86)\\Microsoft Visual Studio\\2017\\BuildTools\\VC\\Tools\\MSVC\\14.16.27023\\bin\\Hostx64\\x64\\lib.exe")
            .args(&[
                "/def:C:\\The Sims 4\\Game\\Bin\\python37_x64.def",
                &format!("/out:{}\\python37_x64.lib", out_dir),
                "/machine:x64",
            ])
            .status();

        if status.is_ok() && status.unwrap().success() {
            println!("cargo:rustc-link-search=native={}", out_dir);
        } else {
            println!("cargo:rustc-link-search=native=.");
        }

        println!("cargo:rustc-link-lib=dylib=python37_x64");
    }
}