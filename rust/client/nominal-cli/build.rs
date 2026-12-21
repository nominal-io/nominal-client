use std::{
    env,
    fmt::Write as FmtWrite,
    fs,
    path::{Path, PathBuf},
};

use prost_reflect::{DescriptorPool, DynamicMessage, MethodDescriptor};

fn main() {
    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());

    // The API definitions ship with the split binding crates: conjure IR with
    // `nominal-api-conjure`, protos with `nominal-api-proto`.
    let conjure_json = find_api_crate_root("nominal-api-conjure", "definitions/conjure")
        .join("definitions/conjure/scout-service-api.conjure.json");
    let proto_root = find_api_crate_root("nominal-api-proto", "definitions/protos");
    let protos_dir = proto_root.join("definitions/protos");
    let includes_dir = proto_root.join("definitions/proto-includes");

    // Rebuild the endpoint tables when Cargo selects a different bindings release.
    println!("cargo:rerun-if-changed=Cargo.toml");
    if let Some(lockfile) = lockfile_path() {
        println!("cargo:rerun-if-changed={}", lockfile.display());
    }
    println!("cargo:rerun-if-changed={}", conjure_json.display());
    println!("cargo:rerun-if-changed={}", protos_dir.display());
    println!("cargo:rerun-if-changed={}", includes_dir.display());

    generate_conjure_endpoints(conjure_json.as_path(), &out_dir);
    let pool = generate_proto_descriptor(protos_dir.as_path(), includes_dir.as_path(), &out_dir);
    generate_grpc_http_endpoints(&pool, &out_dir);
}

fn find_api_crate_root(crate_name: &str, definitions_marker: &str) -> PathBuf {
    if let Ok(meta) = cargo_metadata::MetadataCommand::new().exec() {
        if let Some(package) = meta
            .packages
            .iter()
            .filter(|p| p.name == crate_name)
            .filter(|p| {
                p.manifest_path
                    .parent()
                    .is_some_and(|root| root.as_std_path().join(definitions_marker).exists())
            })
            .max_by_key(|p| p.version.clone())
        {
            if let Some(root) = package.manifest_path.parent() {
                let root = root.as_std_path().to_path_buf();
                return root;
            }
        }
    }

    let cargo_home = env::var_os("CARGO_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".cargo")))
        .expect("neither CARGO_HOME nor HOME is set");

    let registry_src = cargo_home.join("registry/src");
    let version = locked_crate_version(crate_name);
    let mut candidates = Vec::new();

    for registry in fs::read_dir(&registry_src).unwrap_or_else(|e| {
        panic!(
            "failed to read cargo registry source directory {}: {e}",
            registry_src.display()
        )
    }) {
        let registry = registry.expect("failed to read cargo registry entry");
        let path = registry.path();
        if !path.is_dir() {
            continue;
        }

        for package in fs::read_dir(&path).unwrap_or_else(|e| {
            panic!(
                "failed to read cargo registry package directory {}: {e}",
                path.display()
            )
        }) {
            let package = package.expect("failed to read cargo registry package entry");
            let package_path = package.path();
            let Some(name) = package_path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };

            if name == format!("{crate_name}-{version}")
                && package_path.join(definitions_marker).exists()
            {
                candidates.push(package_path);
            }
        }
    }

    candidates.sort();
    candidates
        .pop()
        .unwrap_or_else(|| panic!("{crate_name} crate source not found in cargo registry"))
}

fn lockfile_path() -> Option<PathBuf> {
    let manifest_dir = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap());
    manifest_dir
        .ancestors()
        .map(|dir| dir.join("Cargo.lock"))
        .find(|path| path.is_file())
}

fn locked_crate_version(crate_name: &str) -> String {
    let lockfile = lockfile_path().expect("Cargo.lock not found near the CLI manifest");
    let raw = fs::read_to_string(&lockfile)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", lockfile.display()));

    let mut in_package = false;
    for line in raw.lines() {
        let line = line.trim();
        if line == "[[package]]" {
            in_package = false;
            continue;
        }
        if line == format!("name = \"{crate_name}\"") {
            in_package = true;
            continue;
        }
        if in_package {
            if let Some(version) = line
                .strip_prefix("version = \"")
                .and_then(|rest| rest.strip_suffix('"'))
            {
                return version.to_owned();
            }
        }
    }

    panic!("{crate_name} package not found in {}", lockfile.display());
}

fn generate_conjure_endpoints(json_path: &Path, out_dir: &Path) {
    let raw = fs::read_to_string(json_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", json_path.display()));
    let def: serde_json::Value = serde_json::from_str(&raw).expect("failed to parse conjure JSON");

    let mut entries = String::new();

    for svc in def["services"].as_array().expect("services array") {
        let svc_name = svc["serviceName"]["name"].as_str().unwrap();

        for ep in svc["endpoints"].as_array().expect("endpoints array") {
            let ep_name = ep["endpointName"].as_str().unwrap();
            let method = ep["httpMethod"].as_str().unwrap();
            let path = ep["httpPath"].as_str().unwrap();

            let body_arg = ep["args"]
                .as_array()
                .and_then(|args| args.iter().find(|a| a["paramType"]["type"] == "body"));

            let validate_body = match body_arg {
                None => "None".to_owned(),
                Some(arg) => match conjure_type_to_rust(&arg["type"]) {
                    Ok(rust_ty) => format!(
                        "Some(|s: &str| -> ::std::result::Result<(), ::std::string::String> {{ \
                            ::serde_json::from_str::<{rust_ty}>(s)\
                                .map(|_| ())\
                                .map_err(|e| e.to_string()) \
                        }})"
                    ),
                    // Unknown type – skip validation rather than failing the build
                    Err(_) => "None".to_owned(),
                },
            };

            writeln!(
                entries,
                "    ConjureEndpoint {{ service: {svc_name:?}, name: {ep_name:?}, \
                method: {method:?}, path_template: {path:?}, validate_body: {validate_body} }},",
            )
            .unwrap();
        }
    }

    let src = format!(
        "pub struct ConjureEndpoint {{\n\
            pub service: &'static str,\n\
            pub name: &'static str,\n\
            pub method: &'static str,\n\
            pub path_template: &'static str,\n\
            pub validate_body: Option<fn(&str) -> ::std::result::Result<(), ::std::string::String>>,\n\
        }}\n\n\
        pub static CONJURE_ENDPOINTS: &[ConjureEndpoint] = &[\n{entries}];\n"
    );

    fs::write(out_dir.join("conjure_endpoints.rs"), src)
        .expect("failed to write conjure_endpoints.rs");
}

/// Maps a conjure type JSON node to the fully-qualified Rust type string.
fn conjure_type_to_rust(ty: &serde_json::Value) -> Result<String, String> {
    match ty["type"].as_str().unwrap_or("") {
        "reference" => {
            let pkg = ty["reference"]["package"]
                .as_str()
                .ok_or("missing package")?;
            let name = ty["reference"]["name"].as_str().ok_or("missing name")?;
            // strip_prefix("io.nominal.") – matches what conjure_codegen does with
            // Config::new().strip_prefix("io.nominal")
            let module = pkg
                .strip_prefix("io.nominal.")
                .unwrap_or(pkg)
                .replace('.', "::");
            Ok(format!("::nominal_api::objects::{module}::{name}"))
        }
        "set" => Ok(format!(
            "::std::collections::BTreeSet<{}>",
            conjure_type_to_rust(&ty["set"]["itemType"])?
        )),
        "list" => Ok(format!(
            "::std::vec::Vec<{}>",
            conjure_type_to_rust(&ty["list"]["itemType"])?
        )),
        "map" => Ok(format!(
            "::std::collections::BTreeMap<{}, {}>",
            conjure_type_to_rust(&ty["map"]["keyType"])?,
            conjure_type_to_rust(&ty["map"]["valueType"])?
        )),
        "optional" => Ok(format!(
            "::std::option::Option<{}>",
            conjure_type_to_rust(&ty["optional"]["itemType"])?
        )),
        "primitive" => match ty["primitive"].as_str().unwrap_or("") {
            "STRING" => Ok("::std::string::String".into()),
            "INTEGER" => Ok("i32".into()),
            "DOUBLE" => Ok("f64".into()),
            "BOOLEAN" => Ok("bool".into()),
            "RID" => Ok("::conjure_object::ResourceIdentifier".into()),
            "SAFELONG" => Ok("::conjure_object::SafeLong".into()),
            "DATETIME" => Ok("::conjure_object::DateTime<::conjure_object::Utc>".into()),
            "UUID" => Ok("::conjure_object::Uuid".into()),
            "BEARERTOKEN" => Ok("::conjure_object::BearerToken".into()),
            "BINARY" | "ANY" => Ok("::serde_json::Value".into()),
            other => Err(format!("unknown primitive: {other}")),
        },
        other => Err(format!("unknown conjure type kind: {other}")),
    }
}

fn generate_grpc_http_endpoints(pool: &DescriptorPool, out_dir: &Path) {
    let mut entries = String::new();
    let http = pool
        .get_extension_by_name("google.api.http")
        .expect("missing google.api.http extension");
    for service in pool.services() {
        for rpc in service.methods() {
            let options = rpc.options();
            if options.has_extension(&http) {
                let rule = options.get_extension(&http);
                write_http_rule(
                    &mut entries,
                    &rpc,
                    rule.as_message().expect("expected HttpRule"),
                );
            }
        }
    }

    let src = format!(
        "pub struct GrpcHttpEndpoint {{\n\
            pub service: &'static str,\n\
            pub rpc: &'static str,\n\
            pub method: &'static str,\n\
            pub path_template: &'static str,\n\
            /// \"*\" = whole message is body, a field name = only that field, None = no body\n\
            pub body: Option<&'static str>,\n\
            /// If set, unwrap this field from the response JSON\n\
            pub response_body: Option<&'static str>,\n\
        }}\n\n\
        pub static GRPC_HTTP_ENDPOINTS: &[GrpcHttpEndpoint] = &[\n{entries}];\n"
    );

    fs::write(out_dir.join("grpc_http_endpoints.rs"), src)
        .expect("failed to write grpc_http_endpoints.rs");
}

fn collect_proto_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(rd) = fs::read_dir(dir) {
        for entry in rd.flatten() {
            let path = entry.path();
            if path.is_dir() {
                out.extend(collect_proto_files(&path));
            } else if path.extension().is_some_and(|e| e == "proto") {
                out.push(path);
            }
        }
    }
    out
}

fn write_http_rule(out: &mut String, rpc: &MethodDescriptor, rule: &DynamicMessage) {
    let field = |name: &str| {
        rule.get_field_by_name(name)?
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let (method, path) = ["get", "post", "put", "delete", "patch"]
        .into_iter()
        .find_map(|verb| field(verb).map(|path| (verb.to_ascii_uppercase(), path)))
        .unwrap_or_else(|| panic!("unsupported HTTP binding on {}", rpc.full_name()));
    writeln!(
        out,
        "    GrpcHttpEndpoint {{ service: {:?}, rpc: {:?}, method: {method:?}, \
         path_template: {path:?}, body: {:?}, response_body: {:?} }},",
        rpc.parent_service().full_name(),
        rpc.name(),
        field("body"),
        field("response_body"),
    )
    .unwrap();

    let additional = rule.get_field_by_name("additional_bindings").unwrap();
    for binding in additional.as_list().unwrap() {
        write_http_rule(out, rpc, binding.as_message().expect("expected HttpRule"));
    }
}

fn generate_proto_descriptor(
    protos_dir: &Path,
    includes_dir: &Path,
    out_dir: &Path,
) -> DescriptorPool {
    let descriptor_path = out_dir.join("nominal_descriptor.bin");

    // Paths relative to `protos_dir` keep the protoc command line under the
    // Windows length limit; protoc resolves them against the include paths,
    // which requires `/` separators on every platform.
    // `main` already reruns this script when anything under `protos_dir` changes.
    let proto_file_paths: Vec<PathBuf> = collect_proto_files(protos_dir)
        .iter()
        .map(|p| {
            let relative = p
                .strip_prefix(protos_dir)
                .expect("collected protos are under protos_dir");
            let components: Vec<_> = relative
                .components()
                .map(|c| c.as_os_str().to_str().expect("proto paths are UTF-8"))
                .collect();
            PathBuf::from(components.join("/"))
        })
        .collect();

    // The CLI reads the descriptor at runtime and needs no generated Rust stubs.
    let protoc =
        protoc_bin_vendored::protoc_bin_path().expect("failed to locate the bundled protoc binary");
    prost_build::Config::new()
        .protoc_executable(protoc)
        .file_descriptor_set_path(&descriptor_path)
        .load_fds(&proto_file_paths, &[protos_dir, includes_dir])
        .expect("failed to compile proto descriptors");

    // Decode the original bytes to retain custom method options such as google.api.http.
    let bytes = fs::read(descriptor_path).expect("failed to read proto descriptor");
    DescriptorPool::decode(bytes.as_slice()).expect("failed to decode proto descriptor")
}
