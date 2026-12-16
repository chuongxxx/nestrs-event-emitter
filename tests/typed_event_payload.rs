use event_emitter::event_subscribers_loader::decode_event_payload;
use serde::Deserialize;
use serde_json::json;

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct FilePayload {
    file_id: u64,
}

#[test]
fn one_payload_argument_uses_the_dto_contract() {
    assert_eq!(
        decode_event_payload(&[json!({"fileId": 17})]),
        Ok(FilePayload { file_id: 17 }),
    );
    assert_eq!(
        decode_event_payload::<Option<FilePayload>>(&[json!(null)]),
        Ok(None)
    );
}

#[test]
fn invalid_payload_does_not_expose_data_or_drop_unexpected_arguments() {
    for payload in [vec![], vec![json!({"fileId": 1}), json!(2)]] {
        assert_eq!(
            decode_event_payload::<FilePayload>(&payload)
                .unwrap_err()
                .to_string(),
            "typed event listener requires exactly one payload argument",
        );
    }
    assert_eq!(
        decode_event_payload::<FilePayload>(&[json!({"fileId": "private-input"})])
            .unwrap_err()
            .to_string(),
        "event payload does not match the listener type",
    );
}
