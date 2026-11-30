#![allow(clippy::unwrap_used)]
mod common;
use std::time::Duration;

#[tokio::test]
async fn routes_come_from_the_store_and_follow_notifications() {
    let Some((store, router, _lock)) = common::router().await else {
        return;
    };
    common::register(&store, "c1", 8).await;
    common::register(&store, "c2", 8).await;
    router.refresh_chunks().await.unwrap();
    common::place(&store, "acme", "a", "c1").await;
    assert_eq!(
        router.route("acme", "a").await.unwrap().unwrap().chunk_id,
        "c1"
    );
    // Moving the row behind the router's back is noticed through NOTIFY.
    common::move_agent(&store, "acme", "a", "c2").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        router.route("acme", "a").await.unwrap().unwrap().chunk_id,
        "c2"
    );
}

#[tokio::test]
async fn same_name_in_two_tenants_are_two_agents() {
    let Some((store, router, _lock)) = common::router().await else {
        return;
    };
    common::register(&store, "c1", 8).await;
    common::register(&store, "c2", 8).await;
    router.refresh_chunks().await.unwrap();
    common::place(&store, "acme", "demo", "c1").await;
    common::place(&store, "globex", "demo", "c2").await;
    assert_eq!(
        router
            .route("acme", "demo")
            .await
            .unwrap()
            .unwrap()
            .chunk_id,
        "c1"
    );
    assert_eq!(
        router
            .route("globex", "demo")
            .await
            .unwrap()
            .unwrap()
            .chunk_id,
        "c2"
    );
}

#[tokio::test]
async fn tokens_verify_from_the_store_and_cache() {
    let Some((store, router, _lock)) = common::router().await else {
        return;
    };
    let token = common::token(&store, "acme", false).await;
    let p = router.authenticate(&token).await.unwrap();
    assert_eq!(p.tenant, "acme");
    assert!(!p.platform_admin);
    assert!(router.authenticate("bsr_nope_x").await.is_err());
    assert!(router.authenticate("garbage").await.is_err());
    let wrong = format!("{}x", &token[..token.len() - 1]);
    assert!(router.authenticate(&wrong).await.is_err());
}
