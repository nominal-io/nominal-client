use nominal::NominalClient;

#[tokio::main]
async fn main() -> nominal::Result<()> {
    let nm = NominalClient::from_profile("cac_staging")?;
    let asset = nm
        .assets()
        .get("ri.scout.main.asset.00000000-0000-0000-0000-000000000001")
        .await?;
    println!("{} {}", asset.name(), asset.rid());
    Ok(())
}
