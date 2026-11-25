//! Guard against oversized unoptimized datafusion-proto frames on the normal
//! 2 MiB Tokio worker stack. A subprocess contains a regression's process abort.
use datafusion::{
    logical_expr::{col, lit, LogicalPlanBuilder},
    prelude::SessionContext,
};
use datafusion_proto::{logical_plan::AsLogicalPlan, protobuf::LogicalPlanNode};
use std::process::Command;

#[test]
fn logical_wire_roundtrip_on_normal_worker_stack() {
    const CHILD: &str = "ERICA_SERIALIZATION_STACK_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let result = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "logical_wire_roundtrip_on_normal_worker_stack",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env_remove("RUST_MIN_STACK")
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "normal-stack serializer subprocess failed: {}\n{}\n{}",
            result.status,
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
        return;
    }
    // Explicit size: never depend on the developer's RUST_MIN_STACK setting.
    std::thread::Builder::new()
        .name("normal-worker-stack".into())
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let ctx = SessionContext::new();
            let mut plan = LogicalPlanBuilder::values(vec![vec![lit(42i64)]])
                .unwrap()
                .build()
                .unwrap();
            // A modest 24-level tree: the old debug serializer reserved ~193 KiB
            // at EACH level, exhausting 2 MiB before reaching this leaf.
            for _ in 0..24 {
                plan = LogicalPlanBuilder::from(plan)
                    .filter(col("column1").gt(lit(0i64)))
                    .unwrap()
                    .build()
                    .unwrap();
            }
            let codec = lance::logical_codec();
            let wire = LogicalPlanNode::try_from_logical_plan(&plan, codec.as_ref()).unwrap();
            let mut bytes = Vec::new();
            wire.try_encode(&mut bytes).unwrap();
            let decoded = LogicalPlanNode::try_decode(&bytes).unwrap();
            let restored = decoded
                .try_into_logical_plan(&ctx.task_ctx(), codec.as_ref())
                .unwrap();
            assert_eq!(
                plan.display_indent().to_string(),
                restored.display_indent().to_string()
            );
            let mut reencoded = Vec::new();
            LogicalPlanNode::try_from_logical_plan(&restored, codec.as_ref())
                .unwrap()
                .try_encode(&mut reencoded)
                .unwrap();
            assert_eq!(
                bytes, reencoded,
                "wire roundtrip must not change the protobuf"
            );
        })
        .unwrap()
        .join()
        .unwrap();
}
