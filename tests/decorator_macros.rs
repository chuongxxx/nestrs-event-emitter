#[event_emitter::EventSubscriber]
impl OrderListener {
    #[OnEvent("order.created")]
    fn created() {}
}

struct OrderListener;

#[test]
fn event_subscriber_macro_collects_on_event_metadata() {
    let metadata = OrderListener::event_listener_metadata();
    assert_eq!(metadata[0].0, "created");
    assert_eq!(metadata[0].1.event, "order.created".into());
}
