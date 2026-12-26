use std::io::{BufRead, BufReader, IsTerminal, Write};
use std::time::Duration;

use pi_rs_core::{Error, Result};
use serde_json::{Value, json};

use crate::account::Account;
use crate::{hub, service, store};

#[derive(clap::Parser)]
#[command(
    name = "pi-remote",
    version,
    about = "Operate this Mac's pi-rs sessions from your phone"
)]
struct Cli {
    #[command(subcommand)]
    command: RemoteCommand,
}

#[derive(clap::Subcommand)]
enum RemoteCommand {
    /// Show a code to pair a phone that has the Tachyon AI app.
    Pair {
        /// Tachyon tenant; the active profile's by default.
        #[arg(long)]
        tenant: Option<String>,
        /// Name shown on the phone; this Mac's name by default.
        #[arg(long)]
        name: Option<String>,
    },
    /// Show the connection and the paired phones.
    Status,
    /// Stop a phone from using this Mac.
    Remove {
        /// Phone id from `pi-remote status`.
        phone: String,
    },
    #[command(hide = true)]
    Serve,
}

pub(crate) fn run() -> Result<()> {
    use clap::Parser;
    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
    };
    match Cli::parse().command {
        RemoteCommand::Serve => runtime()?.block_on(hub::serve(store::directory())),
        RemoteCommand::Pair { tenant, name } => pair(tenant, name),
        RemoteCommand::Status => status(),
        RemoteCommand::Remove { phone } => runtime()?.block_on(remove(&phone)),
    }
}

async fn remove(phone: &str) -> Result<()> {
    let directory = store::directory();
    let Some(mut host) = store::load(&directory)? else {
        return Err(Error::Config("no phone is paired".into()));
    };
    if !host.clients.iter().any(|client| client.id == phone) {
        return Err(Error::Config(
            "no phone has this id; see `pi-remote status`".into(),
        ));
    }
    // This Mac's list decides, so removal works without the network.
    host.clients.retain(|client| client.id != phone);
    store::save(&directory, &host)?;
    let reloading = tokio::task::block_in_place(|| exchange(&json!({"type":"reload"})));
    println!("Removed. This phone can no longer use this Mac.");
    if let Err(error) = reloading {
        eprintln!("Warning: restart pi to end an open connection: {error}");
    }
    let id = host.id.clone().unwrap_or_default();
    if let Err(error) = Account::new()?.unpair(&host.tenant, &id, phone).await {
        eprintln!("Warning: the phone still appears in Tachyon: {error}");
    }
    Ok(())
}

/// One question to a running background process; `None` when there is none.
pub(crate) fn exchange(question: &Value) -> Result<Option<Value>> {
    let Ok(mut stream) = std::os::unix::net::UnixStream::connect(hub::socket(&store::directory()))
    else {
        return Ok(None);
    };
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    service::say(&mut stream, question)?;
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line)?;
    Ok(serde_json::from_str(&line).ok())
}

fn status() -> Result<()> {
    let Some(host) = store::load(&store::directory())?.filter(|host| !host.clients.is_empty())
    else {
        println!("No phone is paired. Run `pi-remote pair`.");
        return Ok(());
    };
    let answer = exchange(&json!({"type":"status"}))?;
    match &answer {
        Some(answer) if answer["connected"] == true => println!("{}: connected", host.label),
        Some(answer) => println!(
            "{}: offline ({})",
            host.label,
            plain(answer["problem"].as_str().unwrap_or("connecting"))
        ),
        None => println!("{}: not running; it starts with `pi`", host.label),
    }
    let using = answer
        .map(|answer| answer["phones"].clone())
        .unwrap_or_default();
    for client in &host.clients {
        let here = using
            .as_array()
            .is_some_and(|keys| keys.iter().any(|key| key == client.public_key.as_str()));
        println!(
            "  {}  {}{}",
            plain(&client.id),
            plain(&client.label),
            if here { "  (in use)" } else { "" }
        );
    }
    Ok(())
}

fn pair(tenant: Option<String>, name: Option<String>) -> Result<()> {
    if !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
        // Someone must compare the digits and agree.
        return Err(Error::Config("pairing needs a terminal".into()));
    }
    let directory = store::directory();
    let mut stream = service::reach(&directory)?;
    let label = name.unwrap_or_else(computer_name);
    service::say(
        &mut stream,
        &json!({"type":"pair","tenant":tenant,"label":label}),
    )?;
    let mut reader = BufReader::new(stream.try_clone()?);
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            return Err(Error::Config(
                "the remote background process stopped".into(),
            ));
        }
        let value: Value = serde_json::from_str(&line)?;
        match value["type"].as_str() {
            Some("code") => {
                let link = value["link"].as_str().unwrap_or_default();
                println!("{}", code(link)?);
                println!(
                    "1. Open Tachyon AI on your iPhone, signed in to the same account and tenant."
                );
                println!("2. Open Mac, tap “Mac を追加”, and scan this code.\n");
                println!("The code works once, for 5 minutes. Ctrl-C cancels.");
            }
            Some("confirm") => {
                println!(
                    "\n{} wants to use this Mac. Its screen must show:\n\n    {}\n",
                    value["label"].as_str().unwrap_or("A phone"),
                    value["code"].as_str().unwrap_or_default()
                );
                print!(
                    "Same digits? This phone will read your sessions and can run commands you allow. [y/N] "
                );
                std::io::stdout().flush()?;
                // Keys pressed before the question are not an answer to it.
                // SAFETY: only discards unread input of an open descriptor.
                unsafe { libc::tcflush(libc::STDIN_FILENO, libc::TCIFLUSH) };
                let mut answer = String::new();
                std::io::stdin().read_line(&mut answer)?;
                let accept = matches!(answer.trim(), "y" | "Y" | "yes");
                service::say(
                    &mut stream,
                    &json!({"type":"confirm","accept":accept,"code":value["code"]}),
                )?;
                if !accept {
                    println!("Not paired.");
                    return Ok(());
                }
            }
            Some("left") => println!("The phone disconnected. Scan the code again."),
            Some("paired") => {
                println!(
                    "Paired with {}. Sessions you open with `pi` now appear on the phone.",
                    plain(value["label"].as_str().unwrap_or("the phone"))
                );
                return Ok(());
            }
            Some("failed") => {
                return Err(Error::Config(plain(
                    value["message"].as_str().unwrap_or("pairing failed"),
                )));
            }
            _ => {}
        }
    }
}

/// Text from a server or a phone must not control this terminal.
fn plain(text: &str) -> String {
    text.chars()
        .filter(|character| !character.is_control())
        .take(300)
        .collect()
}

/// Dark modules on a light ground, whatever the terminal's colors are.
fn code(link: &str) -> Result<String> {
    let code = qrcode::QrCode::with_error_correction_level(link, qrcode::EcLevel::L)
        .map_err(|_| Error::Config("could not draw the code".into()))?;
    let width = code.width();
    let dark = |x: usize, y: usize| {
        (2..width + 2).contains(&x)
            && (2..width + 2).contains(&y)
            && code[(x - 2, y - 2)] == qrcode::Color::Dark
    };
    let mut text = String::new();
    for y in (0..width + 4).step_by(2) {
        text.push_str("\x1b[30;107m");
        for x in 0..width + 4 {
            text.push(match (dark(x, y), dark(x, y + 1)) {
                (true, true) => '█',
                (true, false) => '▀',
                (false, true) => '▄',
                (false, false) => ' ',
            });
        }
        text.push_str("\x1b[0m\n");
    }
    Ok(text)
}

fn computer_name() -> String {
    std::process::Command::new("scutil")
        .args(["--get", "ComputerName"])
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|name| name.trim().chars().take(60).collect::<String>())
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "Mac".into())
}
