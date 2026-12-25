use wasm_bindgen::JsValue;

/// Copies within the user gesture: the script runs synchronously up to its first `await`.
pub(crate) fn write_text(text: &str) {
    let copy = js_sys::Function::new_with_args(
        "text",
        concat!("(async () => {\n", include_str!("clipboard.js"), "\n})();"),
    );
    let _ = copy.call1(&JsValue::NULL, &JsValue::from_str(text));
}
