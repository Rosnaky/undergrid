fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo::rerun-if-changed=../../proto/undergrid.proto");

    tonic_prost_build::configure()
        // Needed by protoc before 3.15, like on Ubuntu 22.04
        .protoc_arg("--experimental_allow_proto3_optional")
        .compile_protos(&["../../proto/undergrid.proto"], &["../../proto"])?;
    Ok(())
}
