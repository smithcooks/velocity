use crate::types::{BrowserContext, PendingLink, ProbeResult};
use std::collections::VecDeque;
use std::path::Path;
use std::sync::Mutex;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct Offer {
    pub id: String,
    pub url: String,
    pub probe: Option<ProbeResult>,
    pub from: Option<String>,
    pub signed_in_to: Option<String>,
    pub resumes: Option<crate::types::LinkResumeHint>,
    pub browser: Option<BrowserContext>,
}

impl Offer {
    pub fn to_pending_link(&self) -> PendingLink {
        PendingLink {
            id: self.id.clone(),
            url: self.url.clone(),
            probe: self.probe.clone(),
            from: self.from.clone(),
            signed_in_to: self.signed_in_to.clone(),
            resumes: self.resumes.clone(),
        }
    }
}

#[derive(Default)]
pub struct LinkInbox {
    links: Mutex<VecDeque<Offer>>,
}

impl LinkInbox {
    pub fn push(&self, mut offer: Offer) -> String {
        if offer.id.is_empty() {
            offer.id = Uuid::new_v4().to_string();
        }
        let id = offer.id.clone();
        self.links.lock().unwrap().push_back(offer);
        id
    }

    pub fn list(&self) -> Vec<PendingLink> {
        self.links
            .lock()
            .unwrap()
            .iter()
            .map(Offer::to_pending_link)
            .collect()
    }

    pub fn get(&self, id: &str) -> Option<Offer> {
        self.links
            .lock()
            .unwrap()
            .iter()
            .find(|o| o.id == id)
            .cloned()
    }

    pub fn release(&self, id: &str) {
        self.links.lock().unwrap().retain(|o| o.id != id);
    }
}

pub fn accepted_link(candidate: &str) -> Option<String> {
    let trimmed = candidate.trim();
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("velocity://") {
        if let Ok(parsed) = url::Url::parse(trimmed)
            && let Some(target) = parsed
                .query_pairs()
                .find(|(k, _)| k == "url" || k == "link")
                .map(|(_, v)| v.into_owned())
        {
            return accepted_link(&target);
        }
        return None;
    }
    if lower.starts_with("magnet:?") {
        return Some(trimmed.to_string());
    }
    if lower.starts_with("http://") || lower.starts_with("https://") {
        return Some(trimmed.to_string());
    }
    let path = Path::new(trimmed);
    if !path.is_absolute() {
        return None;
    }
    if !(lower.ends_with(".torrent") || lower.ends_with(".nzb")) {
        return None;
    }
    if path.is_file() {
        Some(trimmed.to_string())
    } else {
        None
    }
}

pub fn is_velocity_wake_uri(candidate: &str) -> bool {
    candidate.trim().to_ascii_lowercase().starts_with("velocity://")
}

pub fn link_from_args(args: &[String]) -> Option<String> {
    args.iter().skip(1).find_map(|arg| accepted_link(arg))
}
