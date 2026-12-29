//! Name a cell, and recover it in another region.

use anyhow::{bail, ensure, Context, Result};
use db_queries::gateway_cells::{self, Activation, CellIdentity, Promotion};

pub const USAGE: &str = "Usage: admin-cli cell <command>
  status                          show the cell ID, epoch, and mode
  init CELL_ID                    name this cell; stop every gateway process first
  promote --cell CELL_ID --epoch N --outage-started-at RFC3339 --old-writer-fenced
                                  enter recovery mode under a higher epoch
  reconcile                       report provider work without changing it
  activate [--override REASON]    hold uncertain work and resume sending";

pub async fn run(pool: &db::PgPool, args: &[String]) -> Result<()> {
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    let mut conn = pool.acquire().await?;
    ensure!(db::is_writable_primary(&mut conn).await?, "cell commands require the cell's writable primary database");
    match args.as_slice() {
        ["status"] => {
            let cell = gateway_cells::load(&mut conn).await?;
            println!("cell: {}", cell.cell_id.as_deref().unwrap_or("unnamed"));
            println!("epoch: {}", cell.epoch);
            println!("mode: {}", cell.mode);
            for (label, at) in [("outage started", cell.outage_started_at), ("recovery started", cell.recovery_started_at),
                                ("outage ended", cell.outage_ended_at)] {
                if let Some(at) = at {
                    println!("{label}: {}", at.to_rfc3339());
                }
            }
        }
        ["init", cell_id] => {
            ensure!(gateway_cells::valid_cell_id(cell_id), "use 1 to 63 lowercase letters, digits, or hyphens");
            ensure!(gateway_cells::initialize(pool, cell_id).await?, "this cell already has an ID");
            println!("cell: {cell_id}\nStart every gateway process with TOKENCRAFT_CELL_ID={cell_id} and TOKENCRAFT_CELL_EPOCH=1.");
        }
        ["promote", rest @ ..] => {
            let (identity, outage_started_at) = promotion(rest)?;
            match gateway_cells::promote(pool, &identity, outage_started_at).await? {
                Promotion::Promoted => println!(
                    "mode: recovering\nepoch: {0}\nStart the recovery processes with TOKENCRAFT_CELL_EPOCH={0}, then run admin-cli cell reconcile.",
                    identity.epoch
                ),
                Promotion::WrongCell => bail!("the database belongs to a different or unnamed cell"),
                Promotion::StaleEpoch => bail!("choose an epoch higher than the recorded one"),
                Promotion::InvalidOutageStart => bail!("the outage must have started within the last seven days"),
            }
        }
        ["reconcile"] => {
            let mut report = serde_json::to_value(gateway_cells::reconciliation(&mut conn).await?)?;
            report["mode"] = gateway_cells::load(&mut conn).await?.mode.into();
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        ["activate"] => activate(pool, None).await?,
        ["activate", "--override", reason] => {
            ensure!((1..=500).contains(&reason.trim().len()), "give a reason of up to 500 characters");
            activate(pool, Some(reason.trim())).await?;
        }
        _ => bail!("{USAGE}"),
    }
    Ok(())
}

async fn activate(pool: &db::PgPool, override_reason: Option<&str>) -> Result<()> {
    match gateway_cells::activate(pool, override_reason).await? {
        Activation::Activated { held } => println!("mode: active\nheld for review: {held}"),
        Activation::NotRecovering => bail!("the cell is not recovering"),
        Activation::Incomplete => bail!(
            "some connectors have not listed their jobs; check admin-cli cell reconcile, or pass --override REASON to hold their unfinished work"
        ),
    }
    Ok(())
}

fn promotion(args: &[&str]) -> Result<(CellIdentity, chrono::DateTime<chrono::Utc>)> {
    let (mut cell, mut epoch, mut outage, mut fenced) = (None, None, None, false);
    let mut args = args.iter();
    while let Some(flag) = args.next() {
        let slot = match *flag {
            "--old-writer-fenced" => {
                fenced = true;
                continue;
            }
            "--cell" => &mut cell,
            "--epoch" => &mut epoch,
            "--outage-started-at" => &mut outage,
            _ => bail!("{USAGE}"),
        };
        ensure!(slot.replace(*args.next().context(USAGE)?).is_none(), "{USAGE}");
    }
    let (Some(cell), Some(epoch), Some(outage)) = (cell, epoch, outage) else { bail!("{USAGE}") };
    ensure!(fenced, "stop or isolate the old writer and workers, then pass --old-writer-fenced");
    Ok((
        CellIdentity { cell_id: cell.to_owned(), epoch: epoch.parse().context("the epoch must be an integer")? },
        chrono::DateTime::parse_from_rfc3339(outage).context("use an RFC 3339 time for the outage start")?.to_utc(),
    ))
}

#[cfg(test)]
mod tests {
    use super::promotion;

    #[test]
    fn promotion_requires_every_argument_and_a_fenced_writer() {
        let complete = ["--cell", "cell-a", "--epoch", "2", "--outage-started-at", "2026-12-29T00:00:00Z", "--old-writer-fenced"];
        assert_eq!(promotion(&complete).unwrap().0.epoch, 2);
        assert!(promotion(&complete[..6]).unwrap_err().to_string().contains("isolate the old writer"));
        assert!(promotion(&complete[2..]).is_err());
        assert!(promotion(&["--epoch", "2", "--epoch", "3"]).is_err());
        assert!(promotion(&["--epoch"]).is_err());
    }
}
