use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use clap::Parser;
use log::{info, warn};
use shreds_proto::preconf::{
    Preconf, SubscribePreconfsRequest, preconf_service_client::PreconfServiceClient,
    preconf_stream_message::Message,
};
use tonic::{
    Request, Status,
    metadata::AsciiMetadataValue,
    service::interceptor::InterceptedService,
    transport::{Channel, Endpoint},
};

const V1_PREFIX: u8 = 0x81;
const SIGNATURE_BYTES: usize = 64;

#[derive(Parser, Debug)]
#[command(about = "Stream post-pack transactions from Astralane's post-pack relay")]
struct Args {
    #[arg(
        long,
        env = "POSTPACK_URL",
        help = "Plaintext gRPC endpoint of the post-pack relay"
    )]
    url: String,

    #[arg(
        long,
        env = "POSTPACK_X_TOKEN",
        help = "Post-pack API key, sent as the `x-token` header"
    )]
    x_token: String,

    #[arg(
        long = "account",
        value_parser = pubkey,
        help = "Deliver transactions that write to this account (repeatable)"
    )]
    accounts: Vec<[u8; 32]>,

    #[arg(
        long = "program",
        value_parser = pubkey,
        help = "Deliver transactions that reference this program (repeatable)"
    )]
    programs: Vec<[u8; 32]>,

    #[arg(
        long = "exclude-account",
        value_parser = pubkey,
        help = "Drop delivered transactions that reference this account (repeatable)"
    )]
    excluded_accounts: Vec<[u8; 32]>,

    #[arg(
        long = "require-account",
        value_parser = pubkey,
        help = "Deliver only transactions that reference every one of these accounts (repeatable)"
    )]
    required_accounts: Vec<[u8; 32]>,

    #[arg(
        long = "signer",
        value_parser = pubkey,
        help = "Deliver only transactions signed by any of these accounts (repeatable)"
    )]
    signers: Vec<[u8; 32]>,

    #[arg(
        long = "exclude-signer",
        value_parser = pubkey,
        help = "Drop transactions signed by this account (repeatable)"
    )]
    excluded_signers: Vec<[u8; 32]>,

    #[arg(
        long = "leader",
        value_parser = pubkey,
        help = "Deliver only transactions from this validator identity (repeatable)"
    )]
    leaders: Vec<[u8; 32]>,

    #[arg(
        long = "leader-region",
        help = "Deliver only transactions from validators in this region, e.g. frankfurt (repeatable)"
    )]
    leader_regions: Vec<String>,

    #[arg(long, help = "Also deliver simple vote transactions")]
    include_votes: bool,

    #[arg(long, help = "Also deliver transactions reported as failed")]
    include_failed: bool,

    #[arg(
        long,
        default_value = "",
        hide_default_value = true,
        help = "JSON predicate for transaction-predicate-matcher"
    )]
    predicate: String,
}

fn pubkey(value: &str) -> Result<[u8; 32]> {
    bs58::decode(value)
        .into_vec()?
        .try_into()
        .map_err(|_| anyhow!("expected a 32-byte base58 pubkey"))
}

fn bytes(keys: &[[u8; 32]]) -> Vec<Vec<u8>> {
    keys.iter().map(|key| key.to_vec()).collect()
}

#[derive(Clone)]
struct XToken(AsciiMetadataValue);

impl tonic::service::Interceptor for XToken {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        req.metadata_mut().insert("x-token", self.0.clone());
        Ok(req)
    }
}

type Client = PreconfServiceClient<InterceptedService<Channel, XToken>>;

async fn connect(args: &Args) -> Result<Client> {
    let channel = Endpoint::from_shared(args.url.clone())?
        .connect_timeout(Duration::from_secs(5))
        .tcp_nodelay(true)
        .connect()
        .await?;
    let token = AsciiMetadataValue::try_from(args.x_token.as_str()).context("invalid x-token")?;
    Ok(PreconfServiceClient::with_interceptor(
        channel,
        XToken(token),
    ))
}

async fn run(args: &Args) -> Result<()> {
    let mut client = connect(args).await.context("connect")?;
    let request = SubscribePreconfsRequest {
        accounts_of_interest: bytes(&args.accounts),
        programs_of_interest: bytes(&args.programs),
        excluded_accounts: bytes(&args.excluded_accounts),
        accounts_required: bytes(&args.required_accounts),
        signers: bytes(&args.signers),
        excluded_signers: bytes(&args.excluded_signers),
        leaders: bytes(&args.leaders),
        leader_regions: args.leader_regions.clone(),
        include_votes: args.include_votes,
        include_failed: args.include_failed,
        predicate: args.predicate.clone(),
    };
    let mut stream = client
        .subscribe_preconfs(request)
        .await
        .context("subscribe")?
        .into_inner();
    info!("subscribed to {}", args.url);

    while let Some(message) = stream.message().await.context("stream error")? {
        if let Some(Message::Preconf(preconf)) = message.message {
            print_transaction(&preconf);
        }
    }
    bail!("stream ended")
}

fn first_signature(transaction: &[u8]) -> Option<&[u8]> {
    let start = match transaction {
        [V1_PREFIX, signatures, ..] => transaction
            .len()
            .checked_sub(usize::from(*signatures) * SIGNATURE_BYTES)?,
        _ => 1,
    };
    transaction.get(start..start + SIGNATURE_BYTES)
}

fn print_transaction(preconf: &Preconf) {
    let signature = first_signature(&preconf.data).map_or("-".into(), |signature| {
        bs58::encode(signature).into_string()
    });
    let index = preconf
        .execution_index
        .map_or("unknown".into(), |index| index.to_string());
    let expected_to_fail = preconf
        .expected_to_fail
        .map_or("unknown".into(), |failed| failed.to_string());
    info!(
        "slot={} index={} sig={} leader={} expected_to_fail={} bytes={}",
        preconf.slot,
        index,
        signature,
        bs58::encode(&preconf.leader).into_string(),
        expected_to_fail,
        preconf.data.len()
    );
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let args = Args::parse();

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                warn!("ctrl-c received, shutting down");
                return Ok(());
            }
            res = run(&args) => {
                if let Err(e) = res {
                    warn!("{e:#}; reconnecting in 1s");
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_signature_is_read_from_every_transaction_version() {
        let first = [7; SIGNATURE_BYTES];
        let second = [8; SIGNATURE_BYTES];
        let message = [1; 100];

        let v0 = [&[2][..], &first, &second, &message].concat();
        assert_eq!(first_signature(&v0), Some(&first[..]));

        let v1 = [&[V1_PREFIX, 2][..], &message, &first, &second].concat();
        assert_eq!(first_signature(&v1), Some(&first[..]));

        assert_eq!(first_signature(&[V1_PREFIX, 2]), None);
        assert_eq!(first_signature(&[]), None);
    }
}
