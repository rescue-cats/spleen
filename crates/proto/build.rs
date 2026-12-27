fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_root = std::path::PathBuf::from("proto");
    let rls_proto = proto_root.join("envoy/service/ratelimit/v3/rls.proto");
    let common_proto = proto_root.join("envoy/extensions/common/ratelimit/v3/ratelimit.proto");
    let base_proto = proto_root.join("envoy/config/core/v3/base.proto");

    println!("cargo:rerun-if-changed={}", rls_proto.display());
    println!("cargo:rerun-if-changed={}", common_proto.display());
    println!("cargo:rerun-if-changed={}", base_proto.display());

    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&[rls_proto], &[proto_root])?;
    Ok(())
}
