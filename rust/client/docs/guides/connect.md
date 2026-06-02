# Connect to Nominal

{.lead}
A {rust:struct}`NominalClient` holds your API key, base URL and workspace. Create one from a saved profile, or from values you pass in.

## From a profile

{rust:method}`from_profile <NominalClient::from_profile>` reads a profile from the Nominal config file. Follow [API Keys Setup](../api-keys-setup.md) to set one up.

```rust
let client = nominal::NominalClient::from_profile("default")?;

// Or use the profile named by the NOMINAL_PROFILE environment variable
let client = nominal::NominalClient::from_profile_env()?;
```

:::{note}
This scopes requests to the workspace associated with the profile. To work in another workspace, create a second `NominalClient` from a profile for that workspace.
:::

## From an API key

If you prefer to store API keys in a different way, pass your API key to the client builder as shown below. [API Keys Setup](../api-keys-setup.md) explains how to generate and retrieve your API key and workspace.

```rust
let client = nominal::NominalClient::builder("<api key>", "<workspace RID>") // DO NOT COMMIT THIS
    .base_url("<base url>") // defaults to https://api.gov.nominal.io/api
    .build()?;
```

:::{note}
Every client and saved profile requires a workspace RID. Use `NominalClient::list_workspaces` to find the workspaces your API key can access.
:::

## Check the connection

Creating a client doesn't contact Nominal. To check that your API key works, get the signed-in user:

```rust
let user = client.users().who_am_i().await?;
println!("Signed in as {}", user.email());
```
