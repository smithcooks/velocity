# Velocity

**Velocity** is a high-speed, multi-network desktop download manager rebuilt in **Rust** with **Tauri v2**, keeping the existing React and Tailwind CSS user interface while replacing Electron and Chromium with native system WebView rendering.

## Highlights

- **Tiny Footprint**: Native Rust + Tauri v2 release executable is **12.78 MiB** (`velocity.exe`, plus `WebView2Loader.dll` at 157 KiB on GNU builds) and the standalone NSIS setup installer is **4.28 MiB** (`Velocity_1.0.0_x64-setup.exe`), using the OS built-in WebView2 runtime instead of bundling Electron/Chromium (~200+ MB).
- **Multi-Network HTTP/HTTPS Acceleration**: Strips HTTP/HTTPS transfers across multiple network interfaces (Wi-Fi, Ethernet, cellular/tethered adapters) with socket binding (`IP_UNICAST_IF` / `IPV6_UNICAST_IF`), adaptive stream scaling, dynamic block splitting, stalled-block hedging, bandwidth limits, and download scheduling.
- **BitTorrent & Magnet Links**: Powered by `librqbit` with DHT, customizable trackers, selective file downloading, piece progress mapping, and peer telemetry.
- **Usenet (NZB / NNTP)**: Native async NNTP/TLS client, multi-connection primary + backup servers, yEnc decoding + CRC32 verification, PAR2 ordering, and post-processing cleanup.
- **Telegram Saved Messages**: Powered by `grammers` (`grammers-client` / `grammers-session`) supporting QR login, phone/OTP, and 2FA password auth with paginated media browsing and multi-reader chunked downloads.
- **Browser Extension Integration**: Companion Chrome and Firefox extension (`extension/`) connecting to Velocity's local Axum HTTP bridge (`127.0.0.1:19288–19290`) with origin validation and one-click confirmation handoffs.
- **Desktop Integration**: System tray controls, close-to-tray, taskbar download progress, single-instance locking, `velocity://` deep links, autostart toggle, and Windows DPAPI secret sealing for proxy/Usenet/Telegram credentials.

## Storage & Size Optimizations

| Metric | Original Electron App | Velocity (Rust + Tauri v2) |
| --- | --- | --- |
| Desktop Runtime Model | Bundled Electron + Chromium | Native binary + OS WebView2 runtime |
| Source Footprint (excl. dependencies/build artifacts) | 4.36 MiB (4,572,730 B) | 2.03 MiB (~2.13 MB) |
| Release Executable (`velocity.exe`) | ~200+ MB distribution | **12.78 MiB** (13,400,576 B) |
| Windows Installer (`Velocity_1.0.0_x64-setup.exe`) | ~70–100+ MB setup | **4.28 MiB** (4,492,551 B) |

Size optimizations configured in `src-tauri/Cargo.toml`:
- `opt-level = "z"`, `lto = "thin"`, `codegen-units = 1`, `panic = "abort"`, and `strip = "symbols"` for release builds.
- Minimal default-feature selection across Tokio, Hyper, Rustls, Axum, `librqbit`, and `grammers`.
- Compressed gzip metadata/history persistence (`flate2` pure-Rust backend) and automatic build artifact exclusions in `.gitignore`.

## Architecture

```text
velocity/
├── src/
│   ├── locales/              # UI translations
│   ├── renderer/             # React + Tailwind CSS UI & Tauri IPC bridge (src/bridge.ts)
│   └── shared/               # Shared frontend/IPC TypeScript types & helpers
├── extension/                # Chromium & Firefox MV3 browser extension
└── src-tauri/
    ├── tauri.conf.json       # Tauri v2 window, bundle, CSP & deep-link configuration
    ├── capabilities/         # Tauri ACL capability permissions
    └── src/
        ├── lib.rs            # Tauri commands, tray icon, taskbar progress, single-instance
        ├── browser_bridge.rs # Local Axum HTTP bridge (127.0.0.1:19288-19290)
        ├── settings.rs       # App settings, schedules, Windows DPAPI secret sealing
        ├── network/          # Adapter discovery, socket binding, TLS/proxy tunneling, limits
        └── download/         # Manager, HTTP engine, BitTorrent, Usenet/NZB/NNTP, Telegram
```

## Development & Build

### Prerequisites

- **Rust** (1.90+) & Cargo (`x86_64-pc-windows-gnu` or `x86_64-pc-windows-msvc`)
- **Node.js** (20+) & npm
- **WebView2 Runtime** (pre-installed on Windows 10/11)

### Commands

```bash
# Install frontend & extension dependencies
npm install

# Typecheck web renderer and browser extension
npm run typecheck

# Build web assets and browser extension bundles (dist/ and extension/dist/)
npm run build:web
npm run build:extension

# Run Rust unit & integration tests + strict Clippy checks
cargo test --manifest-path src-tauri/Cargo.toml
cargo clippy --manifest-path src-tauri/Cargo.toml --all-targets -- -D warnings

# Launch desktop app in development mode
npm run dev

# Build optimized release binary (~12.8 MiB) or NSIS setup installer (~4.3 MiB)
npm run build:bin
npx tauri build --bundles nsis
```

> **Windows GNU note**: If your project directory path contains spaces, `windres` (from `w64devkit`) may split paths passed via `OUT_DIR`. Set `CARGO_TARGET_DIR` to a space-free path (for example `set CARGO_TARGET_DIR=%LOCALAPPDATA%\velocity-target`) before invoking Cargo or Tauri builds.

## License

[MIT](LICENSE)
