use js_sys::Promise;
use wasm_bindgen::{JsCast, JsValue};

/// Copies within the user gesture: the script runs synchronously up to its first `await`. The promise says whether it copied.
pub(crate) fn write_text(text: &str) -> Promise {
    js_sys::Function::new_with_args(
        "text",
        concat!(
            "return (async () => {\n",
            include_str!("clipboard.js"),
            "\n})();"
        ),
    )
    .call1(&JsValue::NULL, &JsValue::from_str(text))
    .expect("an async function returns its promise")
    .unchecked_into()
}
