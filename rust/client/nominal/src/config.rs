use crate::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

pub const CONFIG_VERSION: u32 = 2;

/// Nominal v2 configuration stored at `~/.config/nominal/config.yml`.
///
/// Example format: `nominal/tests/fixtures/config/config-v2-example.yml`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Config {
    profiles: HashMap<String, Profile>,
    version: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Profile {
    base_url: String,
    token: String,
    workspace_rid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub smartcard: Option<SmartcardConfig>,
}

impl Profile {
    pub fn new(base_url: String, token: String, workspace_rid: Option<String>) -> Self {
        Self {
            base_url,
            token,
            workspace_rid,
            smartcard: None,
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn token(&self) -> &str {
        &self.token
    }

    pub fn workspace_rid(&self) -> Option<&str> {
        self.workspace_rid.as_deref()
    }
}

impl Config {
    pub fn empty() -> Self {
        Self {
            profiles: HashMap::new(),
            version: CONFIG_VERSION,
        }
    }

    /// Load the config from the default path, or return an empty v2 config when no file exists.
    pub fn load_or_default() -> Result<Self> {
        match Self::load() {
            Ok(config) => Ok(config),
            Err(crate::Error::ConfigNotFound { .. }) => Ok(Self::empty()),
            Err(err) => Err(err),
        }
    }

    /// Load the config from the default path (`~/.config/nominal/config.yml`).
    pub fn load() -> Result<Self> {
        Self::load_from(&default_config_path()?)
    }

    /// Load the config from an explicit path.
    pub fn load_from(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Err(crate::Error::ConfigNotFound {
                path: path.display().to_string(),
            });
        }

        let contents = fs::read_to_string(path)?;
        Self::from_yaml_str(&contents, path)
    }

    fn from_yaml_str(contents: &str, path: &Path) -> Result<Self> {
        let value: serde_yaml::Value = serde_yaml::from_str(contents)?;
        let Some(mapping) = value.as_mapping() else {
            return Err(crate::Error::ConfigMissingVersion {
                path: path.display().to_string(),
            });
        };

        match mapping.get("version").and_then(|v| v.as_u64()) {
            None => Err(crate::Error::ConfigMissingVersion {
                path: path.display().to_string(),
            }),
            Some(version) if version != u64::from(CONFIG_VERSION) => {
                Err(crate::Error::ConfigUnsupportedVersion {
                    version: version as u32,
                    path: path.display().to_string(),
                })
            }
            Some(_) => {
                let mut config: Config = serde_yaml::from_str(contents)?;
                config.version = CONFIG_VERSION;
                Ok(config)
            }
        }
    }

    pub fn get_profile(&self, name: &str) -> Option<&Profile> {
        self.profiles.get(name)
    }

    pub fn version(&self) -> u32 {
        self.version
    }

    pub fn profiles(&self) -> &HashMap<String, Profile> {
        &self.profiles
    }

    pub fn add_profile(&mut self, name: String, profile: Profile) {
        self.profiles.insert(name, profile);
    }

    pub fn remove_profile(&mut self, name: &str) -> Option<Profile> {
        self.profiles.remove(name)
    }

    /// Save the config to the default path (`~/.config/nominal/config.yml`).
    pub fn save(&self) -> Result<()> {
        self.save_to(&default_config_path()?)
    }

    /// Save the config to an explicit path.
    pub fn save_to(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut to_save = self.clone();
        to_save.version = CONFIG_VERSION;
        let contents = serde_yaml::to_string(&to_save)?;
        fs::write(path, contents)?;
        Ok(())
    }
}

pub fn default_config_path() -> Result<PathBuf> {
    Ok(home_dir()?
        .join(".config")
        .join("nominal")
        .join("config.yml"))
}

fn home_dir() -> Result<PathBuf> {
    dirs::home_dir().ok_or(crate::Error::HomeDirNotFound)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DUMMY_PATH: &str = "test.yml";

    fn fixture_yaml(name: &str) -> String {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/config")
            .join(name);
        fs::read_to_string(path).expect("read fixture")
    }

    #[test]
    fn empty_config_uses_version_two() {
        let config = Config::empty();
        assert_eq!(config.version(), CONFIG_VERSION);
        assert!(config.profiles().is_empty());
    }

    #[test]
    fn parse_enforces_version_two() {
        let yaml = "version: 1\nprofiles:\n  default:\n    base_url: https://api.example/api\n    token: tok\n";
        let err = Config::from_yaml_str(yaml, Path::new(DUMMY_PATH)).unwrap_err();
        assert!(matches!(
            err,
            crate::Error::ConfigUnsupportedVersion { version: 1, .. }
        ));
    }

    #[test]
    fn parse_requires_version_key() {
        let yaml = fixture_yaml("config-v2-bad-example.yml");
        let err = Config::from_yaml_str(&yaml, Path::new(DUMMY_PATH)).unwrap_err();
        assert!(matches!(err, crate::Error::ConfigMissingVersion { .. }));
    }

    #[test]
    fn parse_v2_example_fixture() {
        let yaml = fixture_yaml("config-v2-example.yml");
        let config =
            Config::from_yaml_str(&yaml, Path::new(DUMMY_PATH)).expect("parse example fixture");

        assert_eq!(config.version(), CONFIG_VERSION);
        assert!(config.get_profile("default").is_some());
        assert!(config.get_profile("staging").is_some());
        assert_eq!(
            config
                .get_profile("staging")
                .and_then(Profile::workspace_rid),
            Some("ri.security.example.workspace.00000000-0000-0000-0000-000000000001")
        );
    }

    #[test]
    fn reject_v2_bad_example_fixture() {
        let yaml = fixture_yaml("config-v2-bad-example.yml");
        let err = Config::from_yaml_str(&yaml, Path::new(DUMMY_PATH)).unwrap_err();
        assert!(matches!(err, crate::Error::ConfigMissingVersion { .. }));
    }

    #[test]
    fn example_fixture_roundtrips_via_serialize() {
        let yaml = fixture_yaml("config-v2-example.yml");
        let config =
            Config::from_yaml_str(&yaml, Path::new(DUMMY_PATH)).expect("parse example fixture");

        let serialized = serde_yaml::to_string(&config).expect("serialize");
        let loaded = Config::from_yaml_str(&serialized, Path::new(DUMMY_PATH)).expect("reparse");

        assert_eq!(loaded.version(), config.version());
        assert_eq!(loaded.profiles().len(), config.profiles().len());
        for (name, profile) in config.profiles() {
            let reloaded = loaded
                .get_profile(name)
                .expect("profile present after roundtrip");
            assert_eq!(reloaded.base_url(), profile.base_url());
            assert_eq!(reloaded.token(), profile.token());
            assert_eq!(reloaded.workspace_rid(), profile.workspace_rid());
        }
    }

    #[test]
    fn load_from_missing_path_returns_not_found() {
        let path = Path::new("/nonexistent/path/config.yml");
        let err = Config::load_from(path).unwrap_err();
        assert!(matches!(err, crate::Error::ConfigNotFound { .. }));
    }

    #[test]
    fn empty_config_is_default_shape() {
        let empty = Config::empty();
        assert_eq!(empty.version(), CONFIG_VERSION);
        assert!(empty.profiles().is_empty());
    }

    #[test]
    fn serialize_writes_version_two() {
        let mut config = Config::empty();
        config.add_profile(
            "dev".to_string(),
            Profile::new(
                "https://api.example/api".to_string(),
                "token".to_string(),
                None,
            ),
        );

        let serialized = serde_yaml::to_string(&config).expect("serialize");
        let loaded = Config::from_yaml_str(&serialized, Path::new(DUMMY_PATH)).expect("reparse");
        assert_eq!(loaded.version(), CONFIG_VERSION);
        assert!(loaded.get_profile("dev").is_some());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smartcard_config_roundtrips_through_yaml() {
        let cfg = SmartcardConfig {
            pkcs11_module: PathBuf::from("/usr/lib/opensc-pkcs11.so"),
            cert_fingerprint_sha256: Some("abcd1234".to_string()),
        };
        let yaml = serde_yaml::to_string(&cfg).unwrap();
        let roundtripped: SmartcardConfig = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(roundtripped.pkcs11_module, cfg.pkcs11_module);
        assert_eq!(
            roundtripped.cert_fingerprint_sha256,
            cfg.cert_fingerprint_sha256
        );
    }

    #[test]
    fn smartcard_config_optional_fingerprint_roundtrips() {
        let cfg = SmartcardConfig {
            pkcs11_module: PathBuf::from("/usr/lib/opensc-pkcs11.so"),
            cert_fingerprint_sha256: None,
        };
        let yaml = serde_yaml::to_string(&cfg).unwrap();
        let roundtripped: SmartcardConfig = serde_yaml::from_str(&yaml).unwrap();
        assert!(roundtripped.cert_fingerprint_sha256.is_none());
    }

    #[test]
    fn profile_without_smartcard_roundtrips() {
        let profile = Profile::new(
            "https://api.example.com".into(),
            "mytoken".into(),
            Some("ri.workspace..123".into()),
        );
        let yaml = serde_yaml::to_string(&profile).unwrap();
        assert!(
            !yaml.contains("smartcard"),
            "smartcard field should be absent when None"
        );
        let roundtripped: Profile = serde_yaml::from_str(&yaml).unwrap();
        assert!(roundtripped.smartcard.is_none());
    }

    #[test]
    fn profile_with_smartcard_roundtrips() {
        let mut profile = Profile::new("https://api.example.com".into(), "mytoken".into(), None);
        profile.smartcard = Some(SmartcardConfig {
            pkcs11_module: PathBuf::from("/usr/lib/opensc-pkcs11.so"),
            cert_fingerprint_sha256: None,
        });
        let yaml = serde_yaml::to_string(&profile).unwrap();
        assert!(
            yaml.contains("smartcard"),
            "smartcard field should be present"
        );
        let roundtripped: Profile = serde_yaml::from_str(&yaml).unwrap();
        assert!(roundtripped.smartcard.is_some());
        assert_eq!(
            roundtripped.smartcard.unwrap().pkcs11_module,
            PathBuf::from("/usr/lib/opensc-pkcs11.so")
        );
    }
}
