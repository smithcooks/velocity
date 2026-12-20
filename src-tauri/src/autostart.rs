use tauri::AppHandle;
use tauri_plugin_autostart::ManagerExt;

pub fn sync_open_at_login(app: &AppHandle, enabled: bool) {
    let manager = app.autolaunch();
    if enabled {
        let _ = manager.enable();
    } else {
        let _ = manager.disable();
    }
}

pub fn launched_hidden(args: &[String], open_at_login: bool, start_minimized: bool) -> bool {
    let has_hidden_flag = args.iter().any(|a| a == "--hidden" || a == "--minimized");
    has_hidden_flag || (open_at_login && start_minimized)
}
