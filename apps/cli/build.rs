fn main() {
    println!("cargo:rerun-if-changed=resources/macos/Info.plist");
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos")
        && std::env::var("CARGO_CFG_TARGET_ARCH").as_deref() == Ok("aarch64")
    {
        // pkg-config's Rust integration does not forward the SDK's -Wl,-rpath
        // flag. Embed the directory for binaries and test harnesses so the
        // official SDK's @rpath libraries can be loaded without DYLD_* vars.
        for variable in ["PKG_CONFIG", "PKG_CONFIG_PATH", "PKG_CONFIG_LIBDIR"] {
            println!("cargo:rerun-if-env-changed={variable}");
        }
        let pkg_config = std::env::var_os("PKG_CONFIG").unwrap_or_else(|| "pkg-config".into());
        let output = std::process::Command::new(pkg_config)
            .args(["--variable=libdir", "gstreamer-1.0"])
            .output()
            .expect("run pkg-config to locate the GStreamer runtime");
        assert!(
            output.status.success(),
            "GStreamer was not found; set PKG_CONFIG_PATH to its lib/pkgconfig directory: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let libdir = String::from_utf8(output.stdout).expect("GStreamer library path is UTF-8");
        let libdir = libdir.trim();
        assert!(!libdir.is_empty(), "GStreamer library directory is empty");
        println!("cargo:rustc-link-arg=-Wl,-rpath,{libdir}");

        // Standalone command-line executables need usage descriptions too.
        // Embed them in Mach-O so execution does not depend on an .app bundle.
        let plist =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("resources/macos/Info.plist");
        for bin in ["moqcast-publish", "moqcast-watch"] {
            println!(
                "cargo:rustc-link-arg-bin={bin}=-Wl,-sectcreate,__TEXT,__info_plist,{}",
                plist.display()
            );
        }
    }
}
