fn main() {
    tauri_build::build();

    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows")
        && let Some(out_dir) = std::env::var_os("OUT_DIR")
    {
        let out_dir = std::path::PathBuf::from(out_dir);
        for candidate in ["libresource.a", "resource.lib"] {
            let path = out_dir.join(candidate);
            if path.exists() {
                println!("cargo:rustc-link-arg={}", path.display());
                break;
            }
        }
    }
}
