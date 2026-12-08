use super::*;
use crate::{CatalogChange, OwnedObjectKind as K};
use uuid::Uuid;

#[tokio::test]
async fn namespace_and_view_handoff_receipts_are_not_interchangeable(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let catalog = Arc::new(
        LanceCatalog::open_scoped(temp.path().to_str().unwrap(), "fixture", HashMap::new()).await?,
    );
    let owner = NamespaceIdentity::new(NamespaceOwner::User(Uuid::new_v4()));
    let view = NamespaceIdentity::new(owner.owner);
    let recipient = Uuid::new_v4();
    let ns = vec!["reports".to_string()];
    let v = vec![ns[0].clone(), "weekly".to_string()];
    let change = CatalogChange::CreateOwnedNamespace {
        path: ns.clone(),
        if_not_exists: false,
        identity: owner,
    };
    let db = catalog.scoped_snapshot().await?;
    let intent = db.prepare_create_namespace(&change).await?;
    db.publish_create_namespace(&intent, &change).await?;
    let db = catalog.scoped_snapshot().await?;
    let change = CatalogChange::CreateView {
        path: v.clone(),
        definition: ViewDefinition {
            query: "SELECT 1".into(),
            dependencies: Default::default(),
            root_resolution: true,
            identity: Some(view),
        },
    };
    let intent = db.prepare_create_view(&change).await?;
    db.publish_create_view(&intent, &change).await?;
    for (kind, path, original, wrong) in [
        (K::View, &v, view, K::Table),
        (K::Namespace, &ns, owner, K::View),
    ] {
        let before = catalog.scoped_snapshot().await?;
        let intent = before
            .prepare_owner_transfer(kind, path, original, recipient)
            .await?;
        assert!(before
            .prepare_owner_transfer(wrong, path, original, recipient)
            .await
            .is_err());
        before
            .publish_owner_transfer(&intent, kind, path, original, recipient)
            .await?;
        let after = catalog.scoped_snapshot().await?;
        assert_eq!(
            after
                .committed_owner_transfer(kind, path, original, recipient, &intent)
                .await?,
            Some(0)
        );
        assert_eq!(
            after
                .committed_owner_transfer(wrong, path, original, recipient, &intent)
                .await?,
            None
        );
        assert_eq!(
            after
                .committed_owner_transfer(kind, path, original, Uuid::new_v4(), &intent)
                .await?,
            None
        );
        before
            .publish_owner_transfer(&intent, kind, path, original, recipient)
            .await?;
        assert_eq!(catalog.scoped_snapshot().await?.version(), after.version());
    }
    let after = catalog.scoped_snapshot().await?;
    assert_eq!(
        after.ownership().namespaces[&ns],
        Some(NamespaceIdentity {
            id: owner.id,
            owner: NamespaceOwner::User(recipient)
        })
    );
    assert_eq!(
        after.ownership().relations[&v].1,
        Some(NamespaceIdentity {
            id: view.id,
            owner: NamespaceOwner::User(recipient)
        })
    );
    Ok(())
}
