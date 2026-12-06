use super::registry::*;
use super::SubscriberMode;

#[test]
fn create_get_and_duplicate() {
    let registry = ExchangeRegistry::new(4);
    let a = registry.create("a").unwrap();
    assert!(std::sync::Arc::ptr_eq(&a, &registry.get("a").unwrap()));
    assert!(registry.get("b").is_none());
    assert_eq!(
        registry.create("a").err(),
        Some(ExchangeRegistryError::AlreadyExists("a".to_string()))
    );
    registry.create("b").unwrap();
    assert_eq!(registry.deployments(), vec!["a", "b"]);
}

#[tokio::test]
async fn remove_closes_the_exchange() {
    let registry = ExchangeRegistry::new(4);
    let exchange = registry.create("a").unwrap();
    let mut sub = exchange.subscribe(SubscriberMode::Lossy).unwrap();

    let removed = registry.remove("a").unwrap();
    assert!(removed.is_closed());
    assert!(registry.get("a").is_none());
    assert!(registry.remove("a").is_none());
    assert!(sub.next().await.is_none());

    // The name can be reused.
    assert!(!registry.create("a").unwrap().is_closed());
}
