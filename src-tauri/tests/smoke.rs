use velocity_lib::download::nzb::yenc::decode_yenc;
use velocity_lib::download::plan::{PlanRequest, plan_blocks, plan_download};
use velocity_lib::open_links::accepted_link;
use velocity_lib::settings::{SettingsStore, valid_schedule};
use velocity_lib::types::DownloadSchedule;

#[test]
fn accepts_velocity_deep_links_and_http_urls() {
    assert_eq!(
        accepted_link("velocity://add?url=https%3A%2F%2Fexample.com%2Ffile.zip").as_deref(),
        Some("velocity://add?url=https%3A%2F%2Fexample.com%2Ffile.zip")
    );
    assert_eq!(
        accepted_link("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567").as_deref(),
        Some("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567")
    );
    assert_eq!(
        accepted_link("https://example.com/archive.tar.zst").as_deref(),
        Some("https://example.com/archive.tar.zst")
    );
    assert_eq!(accepted_link("ftp://example.com/file.zip"), None);
}

#[test]
fn http_planner_allocates_blocks_for_enabled_networks() {
    let plan = plan_download(&PlanRequest {
        total_bytes: 64 * 1024 * 1024,
        splittable: true,
        network_count: 2,
        max_block_bytes: None,
    });
    assert!(plan.block_count > 1);
    let blocks = plan_blocks(64 * 1024 * 1024, plan.block_size_bytes);
    assert_eq!(blocks.len(), plan.block_count);
    assert_eq!(blocks[0].range_start, 0);
}

#[test]
fn settings_store_defaults_and_schedule_validation() {
    let dir = std::env::temp_dir().join(format!("velocity-test-{}", uuid::Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&dir);
    let store = SettingsStore::new(&dir);
    let settings = store.load();
    assert!(settings.downloads_at_once.is_none());

    let good = DownloadSchedule {
        enabled: true,
        start_minute: 60,
        end_minute: 120,
        days: vec![1, 2, 3],
        end_date: None,
    };
    assert!(valid_schedule(&good));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn yenc_decoder_decodes_valid_single_part_payload() {
    let raw_data: Vec<u8> = b"Hello Velocity!".iter().map(|&b| b.wrapping_add(42)).collect();
    let crc = crc32fast::hash(b"Hello Velocity!");
    let mut article = b"=ybegin line=128 size=15 name=hello.txt\r\n".to_vec();
    article.extend_from_slice(&raw_data);
    article.extend_from_slice(format!("\r\n=yend size=15 crc32={crc:08x}\r\n").as_bytes());
    let part = decode_yenc(&article).expect("valid yenc");
    assert_eq!(part.data, b"Hello Velocity!");
    assert_eq!(part.file_size, 15);
}
