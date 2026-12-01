use seekstorm_durable::{Backend, Cert, Settings, StoreOp};

pub const INDEX: &str = "docs";

#[allow(dead_code)]
pub struct Env {
    pub backend: Backend,
    pub secret: Cert,
    pub write_a: Cert,
    pub write_b: Cert,
    pub listen: Cert,
    pub round: Cert,
}

pub fn env() -> Env {
    let backend = Backend::in_memory();
    let secret = Cert::secret("secret");
    backend
        .configure(
            &secret,
            Settings {
                n: 4,
                bucket: "bucket".to_owned(),
                prefix: "swarm".to_owned(),
            },
        )
        .unwrap();
    Env {
        backend,
        secret,
        write_a: Cert::write("writer-a", 0),
        write_b: Cert::write("writer-b", 0),
        listen: Cert::listen("listener"),
        round: Cert::round_robin("placer"),
    }
}

pub fn open_shard(env: &Env, shard: u32) {
    env.backend
        .open_virtual_shard(&env.secret, INDEX, shard)
        .unwrap();
}

#[allow(dead_code)]
pub fn assert_publish_order(ops: &[StoreOp]) {
    let put = ops
        .iter()
        .position(|op| matches!(op, StoreOp::Put { .. }))
        .expect("put");
    let len = ops
        .iter()
        .position(|op| matches!(op, StoreOp::ReadLength { .. }))
        .expect("read length");
    let cas = ops
        .iter()
        .position(|op| matches!(op, StoreOp::PointerCas))
        .expect("pointer cas");
    assert!(put < len && len < cas, "publish order was {ops:?}");
}

#[allow(dead_code)]
pub fn count_body(docs: &[seekstorm_durable::StoredDoc], body: &str) -> usize {
    docs.iter().filter(|doc| doc.body == body).count()
}
