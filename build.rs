fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(
            &[
                "proto/compilation_caching_kv.proto",
                "proto/compilation_caching_cas.proto",
            ],
            &["proto"],
        )?;
    Ok(())
}
