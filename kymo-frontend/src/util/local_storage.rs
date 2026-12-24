use web_sys::window;

fn storage() -> Option<web_sys::Storage> {
    window()?.local_storage().ok()?
}

pub fn get(key: &str) -> Option<String> {
    storage()?.get_item(key).ok()?
}

/// Read the canonical key, falling back to the legacy key. Reads are pure:
/// nothing is written or deleted here, so a read-only visit leaves rollback
/// state intact.
pub fn get_migrating(key: &str, legacy_key: &str) -> Option<String> {
    get(key).or_else(|| get(legacy_key))
}

/// Store a value; `false` when storage is unavailable or the browser refused
/// the write (quota, security). Callers that retire legacy state must check it.
pub fn set(key: &str, value: &str) -> bool {
    storage().is_some_and(|storage| storage.set_item(key, value).is_ok())
}

/// Store the canonical value and retire its legacy key only after the browser
/// confirms the write. A quota/security failure must leave rollback state
/// intact rather than deleting the sole durable copy.
pub fn set_migrating(key: &str, legacy_key: &str, value: &str) -> bool {
    let stored = set(key, value);
    if stored {
        remove(legacy_key);
    }
    stored
}

pub fn remove(key: &str) -> bool {
    storage().is_some_and(|storage| storage.remove_item(key).is_ok())
}

/// Remove both the canonical and the legacy key: a reset must not let the next
/// fallback read resurrect the legacy value. `false` when either removal failed
/// (storage unavailable or refused), so callers do not report a reset that did
/// not stick.
pub fn remove_migrating(key: &str, legacy_key: &str) -> bool {
    // `&`, so a failed removal doesn't skip the other.
    remove(key) & remove(legacy_key)
}
